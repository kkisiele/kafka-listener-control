package com.example.kafkademo.control;

import static org.assertj.core.api.Assertions.assertThat;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class ControlMessageParserTest {

    private final ControlMessageParser parser = new ControlMessageParser("my-app");

    private static ConsumerRecord<String, String> record(String key, String value) {
        return new ConsumerRecord<>("listener-control", 0, 7L, key, value);
    }

    @Test
    void parsesStoppedAndStarted() {
        assertThat(parser.parse(record("my-app:listener:orders", "{\"status\":\"STOPPED\"}")))
                .contains(new ListenerCommand("orders", ListenerStatus.STOPPED));
        assertThat(parser.parse(record("my-app:listener:orders", "{\"status\":\"STARTED\"}")))
                .contains(new ListenerCommand("orders", ListenerStatus.STARTED));
    }

    @Test
    void listenerNameMayContainColon() {
        assertThat(parser.parse(record("my-app:listener:a:b", "{\"status\":\"STARTED\"}")))
                .contains(new ListenerCommand("a:b", ListenerStatus.STARTED));
    }

    @Test
    void otherResourceTypesAreIgnored() {
        assertThat(parser.parse(record("my-app:cache:users", "{\"status\":\"STOPPED\"}"))).isEmpty();
    }

    @Test
    void ignoresUnknownJsonFields() {
        assertThat(parser.parse(record("my-app:listener:orders", "{\"status\":\"STARTED\",\"by\":\"ops\"}"))).isPresent();
    }

    @Test
    void messageForAnotherAppIsSkippedEvenIfValueIsGarbage() {
        assertThat(parser.parse(record("other-app:listener:orders", "garbage"))).isEmpty();
        assertThat(parser.parse(record("other-app:listener:orders", null))).isEmpty();
    }

    @Test
    void invalidMessagesAreSkipped() {
        assertThat(parser.parse(record(null, "{\"status\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("no-separator", "{\"status\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("my-app:listener", "{\"status\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("my-app:listener:", "{\"status\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("my-app:orders", "{\"status\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("my-app:listener:orders", null))).isEmpty();
        assertThat(parser.parse(record("my-app:listener:orders", "not json"))).isEmpty();
        assertThat(parser.parse(record("my-app:listener:orders", "{\"state\":\"STARTED\"}"))).isEmpty();
        assertThat(parser.parse(record("my-app:listener:orders", "{\"status\":\"PAUSED\"}"))).isEmpty();
    }
}
