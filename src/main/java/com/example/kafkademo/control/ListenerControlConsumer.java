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
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Applies the compacted control topic: first replays it, then follows it live.
 * <p>
 * Replay runs in {@link #start()}, before the listener registry starts any container: it reads the topic from the
 * beginning up to its end offsets, keeps only the latest status per listener (as if the topic were already
 * compacted) and records once per listener whether it should start with the app. Startup fails only if the topic
 * cannot be read within the timeout.
 * <p>
 * Then a daemon thread continues from the end offsets and applies every message right away. While the registry has
 * not yet started the containers, {@link ListenerControlService#setState} only records the state, so nothing starts early.
 * <p>
 * Invalid messages are logged and skipped (replay and live), unknown listeners at WARN, so one bad message never
 * stops it. No consumer group and no committed offsets, so every instance of the app sees the whole topic. It is not
 * a {@code @KafkaListener}, so it is not in the registry and cannot be stopped through the topic itself.
 */
public class ListenerControlConsumer implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ListenerControlConsumer.class);

    /** How long startup may spend reading the control topic before it fails. Raise it for very large topics. */
    static final Duration STARTUP_READ_TIMEOUT = Duration.ofSeconds(30);

    /** Longer than a container normally needs to stop. */
    private static final Duration DEFAULT_STOP_TIMEOUT = Duration.ofSeconds(15);

    private final Consumer<String, String> consumer;
    private final ControlMessageParser parser;
    private final ListenerControlService service;
    private final int phase;
    private final String topic;
    private final Duration stopTimeout;

    private Thread thread;
    private volatile boolean running;

    /** @param phase lifecycle phase; must be below the listener registry's, so the replay runs before any container */
    public ListenerControlConsumer(Consumer<String, String> consumer,
                               ControlMessageParser parser,
                               ListenerControlService service,
                               int phase,
                               String topic) {
        this(consumer, parser, service, phase, topic, DEFAULT_STOP_TIMEOUT);
    }

    /** @param stopTimeout how long stop() waits for the thread, e.g. while it is stopping a slow container */
    ListenerControlConsumer(Consumer<String, String> consumer,
                        ControlMessageParser parser,
                        ListenerControlService service,
                        int phase,
                        String topic,
                        Duration stopTimeout) {
        this.consumer = consumer;
        this.parser = parser;
        this.service = service;
        this.phase = phase;
        this.topic = topic;
        this.stopTimeout = stopTimeout;
    }

    /** Replays the topic, then follows it live in its own thread. */
    @Override
    public synchronized void start() {
        Map<String, ListenerStatus> replayed = loadListenerStatuses();
        replayed.forEach((listenerId, status) -> {
            try {
                service.setState(listenerId, status);
            } catch (RuntimeException ex) {
                log.error("Could not apply replayed {} for listener '{}', skipping it", status, listenerId, ex);
            }
        });
        log.info("Replayed control topic '{}' ({}), now following it live", topic, replayed);
        running = true;
        thread = new Thread(this::live, "listener-control-live");
        thread.setDaemon(true);
        thread.start();
    }

    @Override
    public synchronized void stop() {
        if (thread == null) {
            return;
        }
        running = false;
        try {
            consumer.wakeup();
        } catch (RuntimeException ex) {
            log.warn("Could not wake up the control consumer", ex);
        }
        try {
            thread.join(stopTimeout.toMillis());
            if (thread.isAlive()) {
                log.warn("Control topic live thread did not stop within {}, interrupting it", stopTimeout);
                thread.interrupt();
                thread.join(1_000);
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
        if (thread.isAlive()) {
            log.error("Control topic live thread is still running; it may use the consumer while it is closed");
        } else {
            discardPendingWakeup();
        }
        thread = null;
    }

    /**
     * wakeup() stays pending if the thread was not inside poll() when stop() called it, and would then make the
     * next Kafka call on this consumer (the replay after a restart) throw. A zero-timeout poll consumes it. Any
     * records it returns are dropped on purpose: a restart replays the whole topic from the beginning anyway.
     */
    private void discardPendingWakeup() {
        try {
            consumer.poll(Duration.ZERO);
        } catch (WakeupException ex) {
            // that was the pending one
        } catch (RuntimeException ex) {
            log.warn("Could not check the control consumer for a pending wakeup", ex);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return phase;
    }

    private void live() {
        try {
            while (running) {
                try {
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(500))) {
                        if (!running) {
                            break; // stopping: do not start or stop listeners any more
                        }
                        handle(record);
                    }
                } catch (WakeupException ex) {
                    // only used by stop()
                } catch (RuntimeException ex) {
                    log.error("Error reading the control topic, retrying", ex);
                    pause();
                }
            }
            log.info("Control topic live updates stopped");
        } catch (Throwable t) {
            log.error("Control topic live updates died, listeners are no longer controlled", t);
        } finally {
            running = false;
        }
    }

    private void handle(ConsumerRecord<String, String> record) {
        try {
            parser.parse(record).ifPresent(command -> service.setState(command.listenerId(), command.status()));
        } catch (RuntimeException ex) {
            log.error("Could not apply control message (offset {}), skipping it", record.offset(), ex);
        }
    }

    private void pause() {
        try {
            Thread.sleep(1_000);
        } catch (InterruptedException ex) {
            running = false;
            Thread.currentThread().interrupt();
            log.info("Control topic live thread interrupted, stopping");
        }
    }

    /**
     * Reads the topic from the beginning up to the end offsets noted now, as if it were already compacted:
     * the latest status per listener. Invalid messages are skipped (the parser logs them), as they are live.
     */
    private Map<String, ListenerStatus> loadListenerStatuses() {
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
