package com.example.kafkademo.control;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;

/** Wiring of the listener control feature: the compacted control topic, the consumer that reads it, and the two
 * lifecycle beans that use that consumer (replay before the registry starts the listeners, live after). */
@Configuration(proxyBeanMethods = false)
class ListenerControlConfiguration {

    /** Compacted: Kafka keeps (at least) the latest message per key, i.e. the latest status per listener. */
    @Bean
    @ConditionalOnProperty(name = "demo.listener-control.create-topic", havingValue = "true", matchIfMissing = true)
    NewTopic listenerControlTopic(@Value("${demo.listener-control.topic}") String topic) {
        return TopicBuilder.name(topic).partitions(1).replicas(1).compact().build();
    }

    /**
     * The consumer shared by the control topic's startup replay and its live updates (used one after the other).
     * No group and no committed offsets, so every instance of the app reads the whole topic.
     */
    @Bean(name = "controlTopicConsumer", destroyMethod = "close")
    Consumer<String, String> controlTopicConsumer(ConsumerFactory<String, String> consumerFactory) {
        Map<String, Object> config = new HashMap<>(consumerFactory.getConfigurationProperties());
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "listener-control-" + UUID.randomUUID());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config.remove(ConsumerConfig.GROUP_ID_CONFIG);
        config.remove(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        return new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer());
    }

    /**
     * Replays the topic at startup: just before the listener registry, which is what starts the containers.
     * <p>
     * The registry is taken as an {@link ObjectProvider} on purpose: a direct parameter would make this bean depend
     * on the registry, and Spring starts a lifecycle bean's dependencies first, whatever their phase. The registry
     * (and so every listener) would then start before the replay, ignoring the STOPPED states.
     */
    @Bean
    ControlTopicAutoStartup controlTopicAutoStartup(@Qualifier("controlTopicConsumer") Consumer<String, String> controlTopicConsumer,
                                            ControlMessageParser parser,
                                            ListenerControlService service,
                                            ObjectProvider<KafkaListenerEndpointRegistry> registry,
                                            @Value("${demo.listener-control.topic}") String topic) {
        return new ControlTopicAutoStartup(controlTopicConsumer, parser, service, registry.getObject().getPhase() - 1, topic);
    }

    /** Follows the topic live: just after the listener registry, once the containers are running. */
    @Bean
    ControlTopicLive controlTopicLive(@Qualifier("controlTopicConsumer") Consumer<String, String> controlTopicConsumer,
                                              ControlMessageParser parser,
                                              ListenerControlService service,
                                              ObjectProvider<KafkaListenerEndpointRegistry> registry) {
        return new ControlTopicLive(controlTopicConsumer, parser, service, registry.getObject().getPhase() + 1);
    }
}
