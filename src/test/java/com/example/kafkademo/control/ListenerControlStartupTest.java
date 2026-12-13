package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Whole app on an embedded broker, with a STOPPED command already on the control topic before any listener is
 * started: that listener must never run, while the others start as usual.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.NONE)
@EmbeddedKafka(topics = "demo-topic", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ListenerControlStartupTest {

    @TestConfiguration
    static class PublishStoppedCommandFirst {

        /** Runs before everything else in the lifecycle, i.e. before the replay and the listener registry. */
        @Bean
        SmartLifecycle stoppedCommand(KafkaTemplate<String, String> template) {
            return new SmartLifecycle() {
                private boolean running;

                @Override
                public void start() {
                    template.send("listener-control", "kafka-demo:listener:demo-listener-a", "{\"status\":\"STOPPED\"}").join();
                    running = true;
                }

                @Override
                public void stop() {
                    running = false;
                }

                @Override
                public boolean isRunning() {
                    return running;
                }

                @Override
                public int getPhase() {
                    return Integer.MIN_VALUE;
                }
            };
        }
    }

    @Autowired
    KafkaListenerEndpointRegistry registry;

    @Test
    void listenerStoppedOnTheTopicDoesNotStartWithTheApp() {
        assertThat(registry.getListenerContainer("demo-listener-a").isRunning()).isFalse();
        assertThat(registry.getListenerContainer("demo-listener-b").isRunning()).isTrue();
    }
}
