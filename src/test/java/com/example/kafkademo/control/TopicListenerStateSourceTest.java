package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class TopicListenerStateSourceTest {

    private static final AtomicInteger TOPIC_COUNTER = new AtomicInteger();
    private static EmbeddedKafkaBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    private String newTopic() {
        String topic = "control-" + TOPIC_COUNTER.incrementAndGet();
        broker.addTopics(topic);
        return topic;
    }

    private void send(String topic, String key, String value) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(topic, key, value)).get();
        }
    }

    private TopicListenerStateSource source(String topic, Duration timeout) {
        var consumerFactory = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.GROUP_ID_CONFIG, "ignored-by-source"),
                new StringDeserializer(), new StringDeserializer());
        return new TopicListenerStateSource(consumerFactory, new ControlMessageParser("my-app"),
                topic, timeout);
    }

    @Test
    void emptyTopicMeansNoStates() {
        assertThat(source(newTopic(), Duration.ofSeconds(10)).load().states()).isEmpty();
    }

    @Test
    void latestMessagePerListenerWinsAndOtherAppsAreIgnored() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:a", "{\"status\":\"STOPPED\"}");
        send(topic, "my-app:b", "{\"status\":\"STOPPED\"}");
        send(topic, "other-app:a", "{\"status\":\"STARTED\"}");
        send(topic, "my-app:a", "{\"status\":\"STARTED\"}");

        assertThat(source(topic, Duration.ofSeconds(10)).load().states())
                .containsExactlyInAnyOrderEntriesOf(Map.of("a", ListenerStatus.STARTED, "b", ListenerStatus.STOPPED));
    }

    @Test
    void invalidMessageFailsTheRead() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:a", "{\"status\":\"PAUSED\"}");

        assertThatThrownBy(() -> source(topic, Duration.ofSeconds(10)).load().states())
                .isInstanceOf(InvalidControlMessageException.class);
    }

    @Test
    void missingTopicFailsTheRead() {
        assertThatThrownBy(() -> source("does-not-exist", Duration.ofSeconds(5)).load().states())
                .isInstanceOf(IllegalStateException.class);
    }
}
