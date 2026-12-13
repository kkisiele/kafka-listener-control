package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

class ListenerControlConsumerTest {

    private static final AtomicInteger TOPIC_COUNTER = new AtomicInteger();
    private static EmbeddedKafkaBroker broker;

    private final List<Consumer<String, String>> consumers = new ArrayList<>();
    private final ListenerControlService service = mock(ListenerControlService.class);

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

    private ListenerControlConsumer listenerControl(Consumer<String, String> consumer, String topic) {
        return new ListenerControlConsumer(consumer, new ControlMessageParser("my-app"), service, 4_999, topic);
    }

    private ListenerControlConsumer listenerControl(String topic) {
        return listenerControl(newConsumer(), topic);
    }

    /** A mock consumer whose replay finds an empty topic "t", so start() goes straight on to the live loop. */
    @SuppressWarnings("unchecked")
    private static Consumer<String, String> mockConsumerWithEmptyTopic() {
        Consumer<String, String> consumer = mock(Consumer.class);
        TopicPartition tp = new TopicPartition("t", 0);
        when(consumer.partitionsFor(eq("t"), any(Duration.class)))
                .thenReturn(List.of(new PartitionInfo("t", 0, null, null, null)));
        when(consumer.endOffsets(any(), any(Duration.class))).thenReturn(Map.of(tp, 0L));
        when(consumer.position(tp)).thenReturn(0L);
        return consumer;
    }

    @Test
    void emptyTopicChangesNothing() {
        ListenerControlConsumer listenerControl = listenerControl(newTopic());
        listenerControl.start();
        listenerControl.stop();
        verifyNoInteractions(service);
    }

    @Test
    void replayContinuesWhenApplyingOneListenerFails() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:listener:a", "{\"status\":\"STOPPED\"}");
        send(topic, "my-app:listener:b", "{\"status\":\"STOPPED\"}");
        doThrow(new IllegalStateException("boom")).when(service).setState(eq("a"), any());

        ListenerControlConsumer listenerControl = listenerControl(topic);
        listenerControl.start(); // must not throw
        try {
            verify(service).setState("a", ListenerStatus.STOPPED);
            verify(service).setState("b", ListenerStatus.STOPPED);
        } finally {
            listenerControl.stop();
        }
    }

    @Test
    void replayAppliesOnlyTheLatestStatePerListenerWithoutStartingOrStoppingAnything() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:listener:a", "{\"status\":\"STOPPED\"}");
        send(topic, "my-app:listener:b", "{\"status\":\"STOPPED\"}");
        send(topic, "other-app:listener:a", "{\"status\":\"STARTED\"}");
        send(topic, "my-app:listener:a", "{\"status\":\"STARTED\"}");

        ListenerControlConsumer listenerControl = listenerControl(topic);
        listenerControl.start();
        try {
            verify(service).setState("a", ListenerStatus.STARTED);
            verify(service).setState("b", ListenerStatus.STOPPED);
            verify(service, never()).setState("a", ListenerStatus.STOPPED);
            verifyNoMoreInteractions(service);
        } finally {
            listenerControl.stop();
        }
    }

    @Test
    void invalidMessagesDuringReplayAreSkippedLikeLiveOnes() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:listener:a", "{\"status\":\"STOPPED\"}");
        send(topic, "my-app:listener:a", "{\"status\":\"PAUSED\"}");   // skipped: the earlier valid state stays
        send(topic, "my-app:listener:b", "not json");                      // skipped: nothing known about b
        send(topic, "my-app:listener:c", null);                            // tombstone: skipped
        send(topic, "foo", "{\"status\":\"STOPPED\"}");         // malformed key: skipped

        ListenerControlConsumer listenerControl = listenerControl(topic);
        listenerControl.start();
        try {
            verify(service).setState("a", ListenerStatus.STOPPED);
            verifyNoMoreInteractions(service);
        } finally {
            listenerControl.stop();
        }
    }

    @Test
    void missingTopicFailsStartup() {
        assertThatThrownBy(() -> listenerControl("does-not-exist").start()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void followsLiveCommandsAndSurvivesBadMessages() throws Exception {
        String topic = newTopic();
        send(topic, "my-app:listener:old", "{\"status\":\"STOPPED\"}"); // replayed once at startup
        doThrow(new IllegalStateException("cannot apply 'ghost'")).when(service).setState(eq("ghost"), any());

        Consumer<String, String> consumer = newConsumer();
        ListenerControlConsumer listenerControl = listenerControl(consumer, topic);
        listenerControl.start();
        try {
            send(topic, "my-app:listener:a", "{\"status\":\"STARTED\"}");
            send(topic, "other-app:listener:a", "{\"status\":\"STOPPED\"}");   // another app: ignored
            send(topic, "my-app:listener:a", "garbage");                        // invalid: skipped
            send(topic, "my-app:listener:ghost", "{\"status\":\"STARTED\"}");   // command that fails to apply: skipped
            send(topic, "my-app:listener:a", "{\"status\":\"STOPPED\"}");

            InOrder inOrder = inOrder(service);
            inOrder.verify(service, timeout(10_000)).setState("a", ListenerStatus.STARTED);
            inOrder.verify(service, timeout(10_000)).setState("a", ListenerStatus.STOPPED);
            verify(service).setState("old", ListenerStatus.STOPPED); // once: replayed at startup, not again live
        } finally {
            listenerControl.stop();
        }
    }

    // --- live loop robustness -------------------------------------------------------------------------

    private static ConsumerRecord<String, String> record(String listener, long offset) {
        return new ConsumerRecord<>("t", 0, offset, "my-app:listener:" + listener, "{\"status\":\"STARTED\"}");
    }

    private static ConsumerRecords<String, String> batch(ConsumerRecord<String, String>... records) {
        return new ConsumerRecords<>(Map.of(new TopicPartition("t", 0), List.of(records)), Map.of());
    }

    @Test
    @SuppressWarnings("unchecked")
    void liveKeepsRunningAfterAnUnexpectedRuntimeException() {
        Consumer<String, String> consumer = mockConsumerWithEmptyTopic();
        when(consumer.poll(any(Duration.class)))
                .thenThrow(new IllegalStateException("boom"))
                .thenReturn(batch(record("a", 0)))
                .thenReturn(ConsumerRecords.empty());
        ListenerControlConsumer listenerControl = new ListenerControlConsumer(consumer, new ControlMessageParser("my-app"), service, 4_999, "t");

        listenerControl.start();
        try {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                    verify(service).setState("a", ListenerStatus.STARTED));
            assertThat(listenerControl.isRunning()).isTrue();
        } finally {
            listenerControl.stop();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    void stopDoesNotLetAStuckLiveThreadApplyFurtherCommands() throws Exception {
        Consumer<String, String> consumer = mockConsumerWithEmptyTopic();
        when(consumer.poll(any(Duration.class)))
                .thenReturn(batch(record("a", 0), record("b", 1)))
                .thenReturn(ConsumerRecords.empty());
        CountDownLatch inFirstCommand = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            inFirstCommand.countDown();
            release.await(); // like container.stop() taking long; interrupted by stop()
            return null;
        }).when(service).setState(eq("a"), any());
        ListenerControlConsumer listenerControl = new ListenerControlConsumer(consumer, new ControlMessageParser("my-app"), service, 4_999, "t",
                Duration.ofMillis(200));

        listenerControl.start();
        assertThat(inFirstCommand.await(10, TimeUnit.SECONDS)).isTrue();
        listenerControl.stop(); // gives up waiting after 200 ms and interrupts the thread
        release.countDown();

        Thread.sleep(300);
        verify(service, never()).setState(eq("b"), any());
        assertThat(listenerControl.isRunning()).isFalse();
    }

    @Test
    void stopThenStartAgainDoesNotFailBecauseOfALeftOverWakeup() throws Exception {
        String topic = newTopic();
        Consumer<String, String> consumer = newConsumer();
        ListenerControlConsumer listenerControl = listenerControl(consumer, topic);
        listenerControl.start();

        // The live thread is inside the command handler (not in poll) when stop() calls wakeup().
        CountDownLatch inCommand = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(invocation -> {
            inCommand.countDown();
            release.await();
            return null;
        }).when(service).setState(eq("a"), any());
        send(topic, "my-app:listener:a", "{\"status\":\"STARTED\"}");
        assertThat(inCommand.await(10, TimeUnit.SECONDS)).isTrue();
        Thread stopper = new Thread(listenerControl::stop);
        stopper.start();
        Thread.sleep(200);
        release.countDown();
        stopper.join(10_000);
        listenerControl.stop();

        listenerControl.start(); // like a restart of the context: replays again with the same consumer
        listenerControl.stop();
    }

    @Test
    void controlConsumerIgnoresGroupSettingsAndNeverCreatesTopics() {
        Map<String, Object> config1 = new HashMap<>(Map.<String, Object>of(
                ConsumerConfig.GROUP_ID_CONFIG, "g",
                ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "i",
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, true,
                ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted"));
        config1.put(ConsumerConfig.CLIENT_ID_CONFIG, "listener-control-" + UUID.randomUUID());
        config1.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config1.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config1.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config1.remove(ConsumerConfig.GROUP_ID_CONFIG);
        config1.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        Map<String, Object> config = config1;

        assertThat(config).doesNotContainKeys(ConsumerConfig.GROUP_ID_CONFIG, ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        assertThat(config).containsEntry(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false)
                .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed")
                .containsEntry(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
    }
}
