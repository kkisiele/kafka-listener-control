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
import org.springframework.context.SmartLifecycle;

/**
 * Replays the compacted control topic at startup, before the listener registry starts any container: reads it
 * from the beginning up to its end offsets, keeps only the latest status per listener (as if the topic were
 * already compacted) and records once per listener whether it should start with the app. Invalid messages are skipped.
 * Startup fails only if the topic cannot be read within the timeout.
 * <p>
 * It leaves the shared control consumer positioned at the end offsets, so {@link ControlTopicLive} continues
 * from there. The two classes only share that consumer bean.
 */
public class ControlTopicAutoStartup implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ControlTopicAutoStartup.class);

    /** How long startup may spend reading the control topic before it fails. Raise it for very large topics. */
    static final Duration STARTUP_READ_TIMEOUT = Duration.ofSeconds(30);

    private final Consumer<String, String> consumer;
    private final ControlMessageParser parser;
    private final ListenerControlService service;
    private final int phase;
    private final String topic;

    private volatile boolean running;

    /** @param phase lifecycle phase; must be below the listener registry's, so the replay runs before any container */
    public ControlTopicAutoStartup(Consumer<String, String> consumer,
                               ControlMessageParser parser,
                               ListenerControlService service,
                               int phase,
                               String topic) {
        this.consumer = consumer;
        this.parser = parser;
        this.service = service;
        this.phase = phase;
        this.topic = topic;
    }

    /** Replays the topic; runs before the registry starts the listener containers. */
    @Override
    public synchronized void start() {
        Map<String, ListenerStatus> replayed = getListenerStatuses();
        replayed.forEach(service::setStartupState);
        log.info("Replayed control topic '{}' ({}), now handing over to the live updates", topic, replayed);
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

    @Override
    public int getPhase() {
        return phase;
    }

    /**
     * Reads the topic from the beginning up to the end offsets noted now, as if it were already compacted:
     * the latest status per listener. Invalid messages are skipped (the parser logs them), as they are live.
     */
    private Map<String, ListenerStatus> getListenerStatuses() {
        final Instant deadline = Instant.now().plus(STARTUP_READ_TIMEOUT);
        Map<String, ListenerStatus> states = new TreeMap<>();
        try {
            List<TopicPartition> partitions = getTopicPartitions();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, STARTUP_READ_TIMEOUT);

            while (!reachedEnd(endOffsets)) {
                if (Instant.now().isAfter(deadline)) {
                    throw new IllegalStateException("Could not read control topic '" + topic + "' within " + STARTUP_READ_TIMEOUT);
                }
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.offset() < endOffsets.get(new TopicPartition(record.topic(), record.partition()))) {
                        parser.parse(record).ifPresent(command -> states.put(command.listenerId(), command.status()));
                    }
                }
            }
            // A last batch may have gone past the end offsets: rewind so the live loop reads those records.
            endOffsets.forEach(consumer::seek);
        } catch (KafkaException ex) {
            throw new IllegalStateException("Could not read control topic '" + topic + "': " + ex.getMessage(), ex);
        }
        return states;
    }

    private List<TopicPartition> getTopicPartitions() {
        List<PartitionInfo> partitions = consumer.partitionsFor(topic, STARTUP_READ_TIMEOUT);
        if (partitions == null || partitions.isEmpty()) {
            throw new IllegalStateException("Control topic '" + topic + "' does not exist");
        }
        return partitions.stream()
                .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
    }

    private boolean reachedEnd(Map<TopicPartition, Long> endOffsets) {
        return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }
}
