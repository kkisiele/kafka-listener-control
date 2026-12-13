package com.example.kafkademo.control;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

/**
 * Drives the listeners from the compacted control topic, with one consumer in two phases.
 * <p>
 * <b>Replay</b> (inside {@link #start()}, before the listener registry starts any container): reads the topic from
 * the beginning up to its end offsets and keeps only the latest status per listener (as if the topic were already
 * compacted), then records once per listener whether it should start with the app. Startup fails if the topic
 * cannot be read within the timeout or contains an invalid message.
 * <p>
 * <b>Live</b> (own thread, same consumer): every later message starts or stops the listener right away. Invalid
 * messages are logged at ERROR and skipped, unknown listeners at WARN, so one bad message never stops the watcher.
 * <p>
 * No consumer group and no committed offsets, so every instance of the app sees the whole topic. It is not a
 * {@code @KafkaListener}, so it is not in the registry and cannot be stopped through the topic itself.
 */
@Component
public class ControlTopicWatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ControlTopicWatcher.class);

    private final ConsumerFactory<String, String> consumerFactory;
    private final ControlMessageParser parser;
    private final ListenerControlService service;
    private final int phase;
    private final String topic;
    private final Duration timeout;

    private Consumer<String, String> consumer;
    private Thread thread;
    private volatile boolean running;

    public ControlTopicWatcher(ConsumerFactory<String, String> consumerFactory,
                               ControlMessageParser parser,
                               ListenerControlService service,
                               KafkaListenerEndpointRegistry registry,
                               @Value("${demo.listener-control.topic}") String topic,
                               @Value("${demo.listener-control.startup-read-timeout}") Duration timeout) {
        this.consumerFactory = consumerFactory;
        this.parser = parser;
        this.service = service;
        this.phase = registry.getPhase() - 1;
        this.topic = topic;
        this.timeout = timeout;
    }

    @Override
    public synchronized void start() {
        consumer = newConsumer();
        try {
            replay();
        } catch (RuntimeException e) {
            consumer.close();
            throw e;
        }
        running = true;
        thread = new Thread(this::follow, "listener-control-watcher");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public synchronized void stop() {
        if (thread == null) {
            return;
        }
        running = false;
        consumer.wakeup();
        try {
            thread.join(5_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        thread = null;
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
        log.info("Replayed control topic '{}' ({}), now following it", topic, replayed);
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

    private void follow() {
        Consumer<String, String> consumer = this.consumer;
        try (consumer) {
            while (running) {
                try {
                    handleLive(consumer.poll(Duration.ofMillis(500)));
                } catch (WakeupException e) {
                    // only used by stop()
                } catch (KafkaException e) {
                    log.error("Error reading the control topic, retrying", e);
                    pause();
                }
            }
        }
        log.info("Control topic watcher stopped");
    }

    private void handleLive(ConsumerRecords<String, String> records) {
        records.forEach(this::handleLive);
    }

    private void handleLive(ConsumerRecord<String, String> record) {
        try {
            parser.parse(record).ifPresent(command -> service.setLiveState(command.listenerId(), command.status()));
        } catch (InvalidControlMessageException e) {
            log.error("Skipping invalid control message: {}", e.getMessage(), e);
        } catch (IllegalArgumentException e) {
            log.warn("Skipping control message (offset {}): {}", record.offset(), e.getMessage());
        } catch (RuntimeException e) {
            log.error("Could not apply control message (offset {}), skipping it", record.offset(), e);
        }
    }

    private boolean reachedEnd(Map<TopicPartition, Long> endOffsets) {
        return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }

    private Consumer<String, String> newConsumer() {
        Map<String, Object> config = new HashMap<>(consumerFactory.getConfigurationProperties());
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "listener-control-" + UUID.randomUUID());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    private void pause() {
        try {
            Thread.sleep(1_000);
        } catch (InterruptedException e) {
            running = false;
            Thread.currentThread().interrupt();
        }
    }
}
