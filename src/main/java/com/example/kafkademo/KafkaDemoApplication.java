package com.example.kafkademo;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class KafkaDemoApplication {

    public static void main(String[] args) {
        // Start an in-process Kafka broker (no Docker needed) and point Spring at it.
        // To use an external Kafka instead, remove this block and set spring.kafka.bootstrap-servers
        // in application.yml (see docker-compose.yml).
        EmbeddedKafkaBroker broker = new EmbeddedKafkaKraftBroker(1, 1, "demo-topic");
        broker.afterPropertiesSet();
        System.setProperty("spring.kafka.bootstrap-servers", broker.getBrokersAsString());
        ControlTopicSeed.seed(broker.getBrokersAsString());
        Runtime.getRuntime().addShutdownHook(new Thread(broker::destroy));

        SpringApplication.run(KafkaDemoApplication.class, args);
    }
}
