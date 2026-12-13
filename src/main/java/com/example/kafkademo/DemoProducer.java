package com.example.kafkademo;

import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Produces an example message to the topic every 3 seconds. */
@Component
public class DemoProducer {

    private static final Logger log = LoggerFactory.getLogger(DemoProducer.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;
    private final AtomicLong counter = new AtomicLong();

    public DemoProducer(KafkaTemplate<String, String> kafkaTemplate, @Value("${demo.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    @Scheduled(initialDelay = 5000, fixedDelay = 3000)
    public void produceExample() {
        long id = counter.incrementAndGet();
        send("key-" + (id % 3), "Example message #" + id + " at " + Instant.now());
    }

    public void send(String key, String value) {
//        log.info("Producing -> topic={} key={} value={}", topic, key, value);
        kafkaTemplate.send(topic, key, value);
    }
}
