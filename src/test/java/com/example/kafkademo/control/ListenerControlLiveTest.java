package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

/** Whole app on an embedded broker: listeners follow commands published to the control topic while running. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@EmbeddedKafka(topics = "demo-topic", bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ListenerControlLiveTest {

    @Autowired
    KafkaListenerEndpointRegistry registry;
    @Autowired
    KafkaTemplate<String, String> template;
    @Autowired
    ControlTopicAutoStartup autoStartup;
    @Autowired
    ControlTopicLive live;

    @Value("${local.server.port}")
    int port;

    private boolean running(String listener) {
        return registry.getListenerContainer(listener).isRunning();
    }

    private void command(String listener, String status) throws Exception {
        template.send("listener-control", "kafka-demo:" + listener, "{\"status\":\"" + status + "\"}").get();
    }

    @Test
    void autoStartupRunsBeforeTheListenerRegistry() {
        assertThat(autoStartup.getPhase()).isEqualTo(registry.getPhase() - 1);
    }

    @Test
    void liveRunsAfterTheListenerRegistry() {
        assertThat(live.getPhase()).isEqualTo(registry.getPhase() + 1);
    }

    @Test
    void listenersFollowTheControlTopic() throws Exception {
        assertThat(running("demo-listener-a")).isTrue();
        assertThat(running("demo-listener-b")).isTrue();

        command("demo-listener-a", "STOPPED");
        await().atMost(Duration.ofSeconds(15)).until(() -> !running("demo-listener-a"));
        assertThat(running("demo-listener-b")).isTrue();

        command("demo-listener-a", "STARTED");
        await().atMost(Duration.ofSeconds(15)).until(() -> running("demo-listener-a"));
    }

    @Test
    void restEndpointPublishesCommandsThatTheLiveUpdatesApply() {
        RestClient http = RestClient.create("http://localhost:" + port);

        http.post().uri("/listeners/demo-listener-b/STOPPED").retrieve().toBodilessEntity();
        await().atMost(Duration.ofSeconds(15)).until(() -> !running("demo-listener-b"));

        http.post().uri("/listeners/demo-listener-b/STARTED").retrieve().toBodilessEntity();
        await().atMost(Duration.ofSeconds(15)).until(() -> running("demo-listener-b"));

        assertThatThrownBy(() -> http.post().uri("/listeners/nope/STARTED").retrieve().toBodilessEntity())
                .isInstanceOf(HttpClientErrorException.NotFound.class);
    }
}
