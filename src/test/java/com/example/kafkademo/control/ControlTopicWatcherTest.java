package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class ControlTopicWatcherTest {

    private static final AtomicInteger TOPIC_COUNTER = new AtomicInteger();
    private static EmbeddedKafkaBroker broker;

    private final List<Consumer<String, String>> consumers = new ArrayList<>();
    private final ListenerControlService service = mock(ListenerControlService.class);
    private final KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);

    @AfterEach
    void closeConsumers() {
        consumers.forEach(Consumer::close);
    }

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

    private Consumer<String, String> newConsumer() {
        Consumer<String, String> consumer = new KafkaConsumer<>(Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false),
                new StringDeserializer(), new StringDeserializer());
        consumers.add(consumer);
        return consumer;
    }

    private ControlTopicWatcher watcher(Consumer<String, String> consumer, String topic) {
        return new ControlTopicWatcher(consumer, new ControlMessageParser("my-app"), service,
                registry, topic, Duration.ofSeconds(10));
    }

    private ControlTopicWatcher watcher(String topic) {
        return watcher(newConsumer(), topic);
    }

    private ControlTopicFollower follower(Consumer<String, String> consumer) {
        return new ControlTopicFollower(consumer, new ControlMessageParser("my-app"), service, registry);
    }

    @Test
    void startsJustBeforeTheListenerRegistry() {
        when(registry.getPhase()).thenReturn(5_000);
        assertThat(watcher("any").getPhase()).isEqualTo(4_999);
    }

    @Test
    void followerStartsJustAfterTheListenerRegistry() {
        when(registry.getPhase()).thenReturn(5_000);
        assertThat(follower(newConsumer()).getPhase()).isEqualTo(5_001);
    }

    @Test
    void emptyTopicChangesNothing() {
        ControlTopicWatcher watcher = watcher(newTopic());
        watcher.start();
        watcher.stop();
        verifyNoInteractions(service);
    }

    @Test
    void replayAppliesOnlyTheLatestStatePerListenerWithoutStartingOrStoppingAnything() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:a", "{\"status\":\"STOPPED\"}");
        send(topic, "my-app:b", "{\"status\":\"STOPPED\"}");
        send(topic, "other-app:a", "{\"status\":\"STARTED\"}");
        send(topic, "my-app:a", "{\"status\":\"STARTED\"}");

        ControlTopicWatcher watcher = watcher(topic);
        watcher.start();
        try {
            verify(service).setStartupState("a", ListenerStatus.STARTED);
            verify(service).setStartupState("b", ListenerStatus.STOPPED);
            verify(service, never()).setStartupState("a", ListenerStatus.STOPPED);
            verifyNoMoreInteractions(service);
        } finally {
            watcher.stop();
        }
    }

    @Test
    void invalidMessageDuringReplayFailsStartup() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:a", "{\"status\":\"PAUSED\"}");

        assertThatThrownBy(() -> watcher(topic).start()).isInstanceOf(InvalidControlMessageException.class);
    }

    @Test
    void missingTopicFailsStartup() {
        assertThatThrownBy(() -> watcher("does-not-exist").start()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void followsLiveCommandsAndSurvivesBadMessages() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:old", "{\"status\":\"STOPPED\"}"); // replayed, never applied live
        doThrow(new IllegalArgumentException("Unknown listener id 'ghost'")).when(service).setLiveState(eq("ghost"), any());

        Consumer<String, String> consumer = newConsumer();
        ControlTopicWatcher watcher = watcher(consumer, topic);
        ControlTopicFollower follower = follower(consumer);
        watcher.start();
        follower.start();
        try {
            send(topic, "my-app:a", "{\"status\":\"STARTED\"}");
            send(topic, "other-app:a", "{\"status\":\"STOPPED\"}");   // another app: ignored
            send(topic, "my-app:a", "garbage");                        // invalid: skipped
            send(topic, "my-app:ghost", "{\"status\":\"STARTED\"}");   // unknown listener: skipped
            send(topic, "my-app:a", "{\"status\":\"STOPPED\"}");

            InOrder inOrder = inOrder(service);
            inOrder.verify(service, timeout(10_000)).setLiveState("a", ListenerStatus.STARTED);
            inOrder.verify(service, timeout(10_000)).setLiveState("a", ListenerStatus.STOPPED);
            verify(service).setStartupState("old", ListenerStatus.STOPPED);
            verify(service, never()).setLiveState(eq("old"), any());
        } finally {
            follower.stop();
            watcher.stop();
        }
    }
}
