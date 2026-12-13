package com.example.kafkademo.control;

import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Key:   {@code app-name:listener-name}
 * Value: {@code {"status":"STARTED"}} or {@code {"status":"STOPPED"}}
 * Only messages whose key starts with this app's name (spring.application.name) are applied.
 */
@Component
public class ControlMessageParser {

    private final String appName;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    public ControlMessageParser(@Value("${spring.application.name}") String appName) {
        this.appName = appName;
    }

    /**
     * @return the command, or empty if the message is addressed to another app
     * @throws InvalidControlMessageException if the message is malformed (including a null value)
     */
    public Optional<ListenerCommand> parse(ConsumerRecord<String, String> record) {
        String key = record.key();
        if (key == null) {
            throw new InvalidControlMessageException(record, "key is null, expected 'app-name:listener-name'");
        }
        int separator = key.indexOf(':');
        if (separator <= 0 || separator == key.length() - 1) {
            throw new InvalidControlMessageException(record, "key must have the form 'app-name:listener-name'");
        }
        if (!key.substring(0, separator).equals(appName)) {
            return Optional.empty();
        }
        String listenerId = key.substring(separator + 1);

        if (record.value() == null) {
            throw new InvalidControlMessageException(record, "value is null (tombstones are not supported)");
        }
        JsonNode status;
        try {
            status = jsonMapper.readTree(record.value()).get("status");
        } catch (JacksonException e) {
            throw new InvalidControlMessageException(record, "value is not valid JSON", e);
        }
        if (status == null || !status.isString()) {
            throw new InvalidControlMessageException(record, "value must be {\"status\":\"STARTED\"|\"STOPPED\"}");
        }
        try {
            return Optional.of(new ListenerCommand(listenerId, ListenerStatus.valueOf(status.asString())));
        } catch (IllegalArgumentException e) {
            throw new InvalidControlMessageException(record, "unknown status '" + status.asString() + "'", e);
        }
    }
}
