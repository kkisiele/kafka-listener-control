package com.example.kafkademo.control;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.stereotype.Component;

/**
 * Replays the compacted control topic at startup, before the listener registry starts any container: reads it
 * from the beginning up to its end offsets, keeps only the latest status per listener (as if the topic were
 * already compacted) and records once per listener whether it should start with the app. Startup fails if the
 * topic cannot be read within the timeout or contains an invalid message.
 * <p>
 * It leaves the shared control consumer positioned at the end offsets, so {@link ControlTopicFollower} continues
 * from there. The two classes only share that consumer bean.
 */
@Component
public class ControlTopicWatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ControlTopicWatcher.class);

    private final Consumer<String, String> consumer;
    private final ControlMessageParser parser;
    private final ListenerControlService service;
    private final int phase;
    private final String topic;
    private final Duration timeout;

    private volatile boolean running;

    public ControlTopicWatcher(@Qualifier("controlTopicConsumer") Consumer<String, String> consumer,
                               ControlMessageParser parser,
                               ListenerControlService service,
                               KafkaListenerEndpointRegistry registry,
                               @Value("${demo.listener-control.topic}") String topic,
                               @Value("${demo.listener-control.startup-read-timeout}") Duration timeout) {
        this.consumer = consumer;
        this.parser = parser;
        this.service = service;
        this.phase = registry.getPhase() - 1;
        this.topic = topic;
        this.timeout = timeout;
    }

    /** Replays the topic; runs before the registry starts the listener containers. */
    @Override
    public synchronized void start() {
        replay();
        running = true;
    }

    @Override
    public synchronized void stop() {
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /** Always just before the listener registry, which is what starts the listener containers. */
    @Override
    public int getPhase() {
        return phase;
    }

    private void replay() {
        Map<String, ListenerStatus> replayed = getReplayedListenerStatuses();
        replayed.forEach(service::setStartupState);
        log.info("Replayed control topic '{}' ({}), now handing over to the live follower", topic, replayed);
    }

    /**
     * Reads the topic from the beginning up to the end offsets noted now, as if it were already compacted:
     * the latest status per listener. An invalid message in that range fails the startup.
     */
    private Map<String, ListenerStatus> getReplayedListenerStatuses() {
        Instant deadline = Instant.now().plus(timeout);
        Map<String, ListenerStatus> states = new TreeMap<>();
        try {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic, timeout);
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                throw new IllegalStateException("Control topic '" + topic + "' does not exist");
            }
            List<TopicPartition> partitions = partitionInfos.stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, timeout);

            while (!reachedEnd(endOffsets)) {
                if (Instant.now().isAfter(deadline)) {
                    throw new IllegalStateException("Could not read control topic '" + topic + "' within " + timeout);
                }
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.offset() < endOffsets.get(new TopicPartition(record.topic(), record.partition()))) {
                        parser.parse(record).ifPresent(command -> states.put(command.listenerId(), command.status()));
                    }
                }
            }
            // A last batch may have gone past the end offsets: rewind so the live loop reads those records.
            endOffsets.forEach(consumer::seek);
        } catch (KafkaException e) {
            throw new IllegalStateException("Could not read control topic '" + topic + "': " + e.getMessage(), e);
        }
        return states;
    }

    private boolean reachedEnd(Map<TopicPartition, Long> endOffsets) {
        return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }
}
