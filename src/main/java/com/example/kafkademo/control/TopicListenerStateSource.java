package com.example.kafkademo.control;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.stereotype.Component;

/**
 * Reads the whole compacted control topic (from the beginning up to the end offsets at the time of the call)
 * and returns the latest status per listener of this app.
 *
 * Every instance reads the full topic itself: manual partition assignment, no consumer group, no committed offsets.
 * Fails (exception) if the topic cannot be read within the timeout or contains an invalid message for any app.
 * The returned end offsets are where {@link ControlTopicWatcher} continues, so no message is missed in between.
 */
@Component
public class TopicListenerStateSource {

    private static final Logger log = LoggerFactory.getLogger(TopicListenerStateSource.class);

    private final ConsumerFactory<String, String> consumerFactory;
    private final ControlMessageParser parser;
    private final String topic;
    private final Duration timeout;

    public TopicListenerStateSource(ConsumerFactory<String, String> consumerFactory,
                                    ControlMessageParser parser,
                                    @Value("${demo.listener-control.topic}") String topic,
                                    @Value("${demo.listener-control.startup-read-timeout}") Duration timeout) {
        this.consumerFactory = consumerFactory;
        this.parser = parser;
        this.topic = topic;
        this.timeout = timeout;
    }

    /** Latest status per listener of this app, plus the end offsets up to which the topic was read. */
    public record Snapshot(Map<String, ListenerStatus> states, Map<TopicPartition, Long> endOffsets) {
    }

    /** A consumer with no group and no committed offsets, so every instance sees the whole topic. */
    Consumer<String, String> newConsumer(String clientIdPrefix) {
        Map<String, Object> config = new HashMap<>(consumerFactory.getConfigurationProperties());
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, clientIdPrefix + "-" + UUID.randomUUID());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    public Snapshot load() {
        Instant deadline = Instant.now().plus(timeout);
        Map<String, ListenerStatus> states = new HashMap<>();
        Map<TopicPartition, Long> endOffsets;
        try (Consumer<String, String> consumer = newConsumer("listener-control-startup")) {

            List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic, timeout);
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                throw new IllegalStateException("Control topic '" + topic + "' does not exist");
            }
            List<TopicPartition> partitions = partitionInfos.stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            endOffsets = consumer.endOffsets(partitions, timeout);

            while (!reachedEnd(consumer, endOffsets)) {
                if (Instant.now().isAfter(deadline)) {
                    throw new IllegalStateException("Could not read control topic '" + topic + "' within " + timeout);
                }
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    if (record.offset() >= endOffsets.get(tp)) {
                        continue; // written after we started; the watcher handles it
                    }
                    parser.parse(record).ifPresent(command -> states.put(command.listenerId(), command.status()));
                }
            }
        } catch (KafkaException e) {
            throw new IllegalStateException("Could not read control topic '" + topic + "': " + e.getMessage(), e);
        }
        log.info("Read control topic '{}': {}", topic, states);
        return new Snapshot(states, endOffsets);
    }

    private static boolean reachedEnd(Consumer<String, String> consumer, Map<TopicPartition, Long> endOffsets) {
        return endOffsets.entrySet().stream().allMatch(e -> consumer.position(e.getKey()) >= e.getValue());
    }
}
