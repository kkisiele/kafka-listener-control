package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class ControlMessageParserTest {

    private final ControlMessageParser parser = new ControlMessageParser("my-app");

    private static ConsumerRecord<String, String> record(String key, String value) {
        return new ConsumerRecord<>("listener-control", 0, 7L, key, value);
    }

    @Test
    void parsesStoppedAndStarted() {
        assertThat(parser.parse(record("my-app:orders", "{\"status\":\"STOPPED\"}")))
                .contains(new ListenerCommand("orders", ListenerStatus.STOPPED));
        assertThat(parser.parse(record("my-app:orders", "{\"status\":\"STARTED\"}")))
                .contains(new ListenerCommand("orders", ListenerStatus.STARTED));
    }

    @Test
    void listenerNameMayContainColon() {
        assertThat(parser.parse(record("my-app:a:b", "{\"status\":\"STARTED\"}")))
                .contains(new ListenerCommand("a:b", ListenerStatus.STARTED));
    }

    @Test
    void ignoresUnknownJsonFields() {
        assertThat(parser.parse(record("my-app:orders", "{\"status\":\"STARTED\",\"by\":\"ops\"}"))).isPresent();
    }

    @Test
    void messageForAnotherAppIsSkippedEvenIfValueIsGarbage() {
        assertThat(parser.parse(record("other-app:orders", "garbage"))).isEmpty();
        assertThat(parser.parse(record("other-app:orders", null))).isEmpty();
    }

    @Test
    void invalidMessagesThrowWithRecordCoordinates() {
        assertThatThrownBy(() -> parser.parse(record(null, "{\"status\":\"STARTED\"}")))
                .isInstanceOf(InvalidControlMessageException.class);
        assertThatThrownBy(() -> parser.parse(record("no-separator", "{\"status\":\"STARTED\"}")))
                .isInstanceOf(InvalidControlMessageException.class);
        assertThatThrownBy(() -> parser.parse(record("my-app:", "{\"status\":\"STARTED\"}")))
                .isInstanceOf(InvalidControlMessageException.class);
        assertThatThrownBy(() -> parser.parse(record("my-app:orders", null)))
                .isInstanceOf(InvalidControlMessageException.class).hasMessageContaining("tombstone");
        assertThatThrownBy(() -> parser.parse(record("my-app:orders", "not json")))
                .isInstanceOf(InvalidControlMessageException.class);
        assertThatThrownBy(() -> parser.parse(record("my-app:orders", "{\"state\":\"STARTED\"}")))
                .isInstanceOf(InvalidControlMessageException.class);
        assertThatThrownBy(() -> parser.parse(record("my-app:orders", "{\"status\":\"PAUSED\"}")))
                .isInstanceOf(InvalidControlMessageException.class)
                .hasMessageContaining("PAUSED").hasMessageContaining("offset=7");
    }
}
