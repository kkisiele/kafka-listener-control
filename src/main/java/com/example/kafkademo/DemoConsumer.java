package com.example.kafkademo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Two listeners on the same topic (the id doubles as their consumer group, so both get every message). */
@Component
public class DemoConsumer {

    private static final Logger log = LoggerFactory.getLogger(DemoConsumer.class);

    @KafkaListener(id = "demo-listener-a", topics = "${demo.topic}")
    public void listenerA(ConsumerRecord<String, String> record) {
        log(record, "demo-listener-a");
    }

    @KafkaListener(id = "demo-listener-b", topics = "${demo.topic}")
    public void listenerB(ConsumerRecord<String, String> record) {
        log(record, "demo-listener-b");
    }

    private void log(ConsumerRecord<String, String> record, String listener) {
        log.info("Consumed <- listener={} topic={} partition={} offset={} key={} value={}",
                listener, record.topic(), record.partition(), record.offset(), record.key(), record.value());
    }
}
