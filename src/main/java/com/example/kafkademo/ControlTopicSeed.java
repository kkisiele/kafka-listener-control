package com.example.kafkademo;

import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Demo only: right after the embedded broker starts (and before Spring starts), creates the compacted
 * control topic and publishes some initial listener commands. Remove when using a real Kafka.
 * Names must match spring.application.name and demo.listener-control.topic.
 */
final class ControlTopicSeed {

    private static final String TOPIC = "listener-control";
    private static final String APP = "kafka-demo";

    private ControlTopicSeed() {
    }

    static void seed(String bootstrapServers) {
        try (Admin admin = Admin.create(Map.<String, Object>of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1).configs(Map.of("cleanup.policy", "compact"))))
                    .all().get();
        } catch (Exception ex) {
            throw new IllegalStateException("Could not create control topic " + TOPIC, ex);
        }

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(
                Map.<String, Object>of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers),
                new StringSerializer(), new StringSerializer())) {
            send(producer, "demo-listener-a", "STOPPED");
            send(producer, "demo-listener-a", "STARTED");
            send(producer, "demo-listener-a", "STOPPED");
            send(producer, "demo-listener-a", "STARTED");
            send(producer, "demo-listener-a", "STOPPED");


            send(producer, "demo-listener-b", "STOPPED");
            producer.flush();
        }
    }

    private static void send(KafkaProducer<String, String> producer, String listener, String status) {
        try {
            producer.send(new ProducerRecord<>(TOPIC, APP + ":listener:" + listener, "{\"status\":\"" + status + "\"}")).get();
        } catch (Exception ex) {
            throw new IllegalStateException("Could not publish control message for " + listener, ex);
        }
    }
}
