package com.example.kafkademo.control;

import java.time.Duration;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Applies the control topic live: every message starts or stops the listener right away. Runs in its own thread
 * and starts only after the listener registry has started the containers (see its phase); it stops before them
 * on shutdown. Continues from wherever the shared control consumer is positioned.
 * <p>
 * Invalid messages are logged at ERROR and skipped, unknown listeners at WARN, so one bad message never stops it.
 * No consumer group and no committed offsets, so every instance of the app sees the whole topic. It is not a
 * {@code @KafkaListener}, so it is not in the registry and cannot be stopped through the topic itself.
 */
class ControlTopicLive implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(ControlTopicLive.class);

    private final Consumer<String, String> consumer;
    private final ControlMessageParser parser;
    private final ListenerControlService service;
    private final int phase;

    private Thread thread;
    private volatile boolean running;

    /** @param phase lifecycle phase; must be above the listener registry's, so it starts after the containers */
    ControlTopicLive(Consumer<String, String> consumer,
                         ControlMessageParser parser,
                         ListenerControlService service,
                         int phase) {
        this.consumer = consumer;
        this.parser = parser;
        this.service = service;
        this.phase = phase;
    }

    @Override
    public synchronized void start() {
        running = true;
        thread = new Thread(this::follow, "listener-control-live");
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

    @Override
    public int getPhase() {
        return phase;
    }

    private void follow() {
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
        log.info("Control topic live updates stopped");
    }

    private void handle(ConsumerRecord<String, String> record) {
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

    private void pause() {
        try {
            Thread.sleep(1_000);
        } catch (InterruptedException e) {
            running = false;
            Thread.currentThread().interrupt();
        }
    }
}
