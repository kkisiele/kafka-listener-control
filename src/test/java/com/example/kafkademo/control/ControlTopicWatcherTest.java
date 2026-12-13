package com.example.kafkademo.control;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.time.Duration;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class ControlTopicWatcherTest {

    private static final String TOPIC = "control-watch";
    private static EmbeddedKafkaBroker broker;

    @BeforeAll
    static void startBroker() {
        broker = new EmbeddedKafkaKraftBroker(1, 1, TOPIC);
        broker.afterPropertiesSet();
    }

    @AfterAll
    static void stopBroker() {
        broker.destroy();
    }

    private void send(String key, String value) throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.<String, Object>of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString()),
                new StringSerializer(), new StringSerializer())) {
            producer.send(new ProducerRecord<>(TOPIC, key, value)).get();
        }
    }

    @Test
    void followsLiveCommandsAndSurvivesBadMessages() throws Exception {
        send("my-app:old", "{\"status\":\"STOPPED\"}"); // before the watcher starts: belongs to the startup read

        var consumerFactory = new DefaultKafkaConsumerFactory<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"),
                new StringDeserializer(), new StringDeserializer());
        var parser = new ControlMessageParser("my-app");
        var source = new TopicListenerStateSource(consumerFactory, parser, TOPIC, Duration.ofSeconds(10));
        var snapshot = source.load();

        ListenerControlService service = mock(ListenerControlService.class);
        doThrow(new IllegalArgumentException("Unknown listener id 'ghost'")).when(service).apply(eq("ghost"), any());
        var watcher = new ControlTopicWatcher(source, parser, service);
        watcher.start(snapshot.endOffsets());
        try {
            send("my-app:a", "{\"status\":\"STARTED\"}");
            send("other-app:a", "{\"status\":\"STOPPED\"}");   // another app: ignored
            send("my-app:a", "garbage");                        // invalid: skipped
            send("my-app:ghost", "{\"status\":\"STARTED\"}");   // unknown listener: skipped
            send("my-app:a", "{\"status\":\"STOPPED\"}");

            InOrder inOrder = inOrder(service);
            inOrder.verify(service, timeout(10_000)).apply("a", ListenerStatus.STARTED);
            inOrder.verify(service, timeout(10_000)).apply("a", ListenerStatus.STOPPED);
            verify(service, never()).apply(eq("old"), any());
        } finally {
            watcher.stop();
        }
    }
}
