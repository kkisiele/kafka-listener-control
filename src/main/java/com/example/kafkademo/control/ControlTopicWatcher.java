package com.example.kafkademo.control;

import java.time.Duration;
import java.util.Map;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Follows the control topic while the app is running and starts/stops listeners accordingly.
 * Not a {@code @KafkaListener}, so it is not in the registry and cannot be stopped through the topic itself.
 *
 * A bad message never stops the watcher: invalid messages are logged at ERROR and skipped,
 * commands for unknown listeners are logged at WARN and skipped.
 */
@Component
public class ControlTopicWatcher {

    private static final Logger log = LoggerFactory.getLogger(ControlTopicWatcher.class);

    private final TopicListenerStateSource source;
    private final ControlMessageParser parser;
    private final ListenerControlService service;

    private volatile boolean running;
    private Consumer<String, String> consumer;
    private Thread thread;

    public ControlTopicWatcher(TopicListenerStateSource source, ControlMessageParser parser,
                               ListenerControlService service) {
        this.source = source;
        this.parser = parser;
        this.service = service;
    }

    /** @param startOffsets where to continue, normally {@link TopicListenerStateSource.Snapshot#endOffsets()} */
    public synchronized void start(Map<TopicPartition, Long> startOffsets) {
        consumer = source.newConsumer("listener-control-watcher");
        consumer.assign(startOffsets.keySet());
        startOffsets.forEach(consumer::seek);
        running = true;
        thread = new Thread(this::run, "listener-control-watcher");
        thread.setDaemon(true);
        thread.start();
    }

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

    private void run() {
        Consumer<String, String> consumer = this.consumer;
        try (consumer) {
            while (running) {
                try {
                    consumer.poll(Duration.ofMillis(500)).forEach(this::handle);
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

    private void handle(ConsumerRecord<String, String> record) {
        try {
            parser.parse(record).ifPresent(command -> service.apply(command.listenerId(), command.status()));
        } catch (InvalidControlMessageException e) {
            log.error("Skipping invalid control message: {}", e.getMessage(), e);
        } catch (IllegalArgumentException e) {
            log.warn("Skipping control message (offset {}): {}", record.offset(), e.getMessage());
        } catch (RuntimeException e) {
            log.error("Could not apply control message (offset {}), skipping it", record.offset(), e);
        }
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
