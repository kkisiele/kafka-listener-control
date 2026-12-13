package com.example.kafkademo;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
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

    /** Compacted: Kafka keeps (at least) the latest message per key, i.e. the latest status per listener. */
    @Bean
    @ConditionalOnProperty(name = "demo.listener-control.create-topic", havingValue = "true", matchIfMissing = true)
    NewTopic listenerControlTopic(@Value("${demo.listener-control.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).compact().build();
    }
}
