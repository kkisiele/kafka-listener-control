package com.example.kafkademo.control;

import java.util.Optional;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Key:   {@code app-name:listener:listener-name} (other resource types, e.g. {@code app-name:cache:cache-name},
 *        may be added later; unknown types are ignored)
 * Value: {@code {"status":"STARTED"}} or {@code {"status":"STOPPED"}}
 * Only messages whose key starts with this app's name (spring.application.name) are applied.
 */
@Component
public class ControlMessageParser {

    private static final Logger log = LoggerFactory.getLogger(ControlMessageParser.class);

    private static final String LISTENER_TYPE = "listener";

    private final String appName;
    private final JsonMapper jsonMapper = JsonMapper.builder().build();

    public ControlMessageParser(@Value("${spring.application.name}") String appName) {
        this.appName = appName;
    }

    /**
     * Same for the startup replay and for live messages: a bad message is logged at WARN and skipped, it never
     * fails anything.
     *
     * @return the command, or empty if the message is addressed to another app or is invalid (including a null
     *         value)
     */
    public Optional<ListenerCommand> parse(ConsumerRecord<String, String> record) {
        String key = record.key();
        if (key == null) {
            return skip(record, "key is null, expected 'app-name:listener-name'", null);
        }
        int appEnd = key.indexOf(':');
        int typeEnd = appEnd < 0 ? -1 : key.indexOf(':', appEnd + 1);
        if (appEnd <= 0 || typeEnd <= appEnd + 1 || typeEnd == key.length() - 1) {
            return skip(record, "key must have the form 'app-name:type:name'", null);
        }
        if (!key.substring(0, appEnd).equals(appName)) {
            return Optional.empty();
        }
        String type = key.substring(appEnd + 1, typeEnd);
        if (!LISTENER_TYPE.equals(type)) {
            log.debug("Ignoring control message of unsupported type '{}' (key={})", type, key);
            return Optional.empty();
        }
        String listenerId = key.substring(typeEnd + 1);

        if (record.value() == null) {
            return skip(record, "value is null (tombstones are not supported)", null);
        }
        JsonNode status;
        try {
            status = jsonMapper.readTree(record.value()).get("status");
        } catch (JacksonException ex) {
            return skip(record, "value is not valid JSON", ex);
        }
        if (status == null || !status.isString()) {
            return skip(record, "value must be {\"status\":\"STARTED\"|\"STOPPED\"}", null);
        }
        try {
            return Optional.of(new ListenerCommand(listenerId, ListenerStatus.valueOf(status.asString())));
        } catch (IllegalArgumentException ex) {
            return skip(record, "unknown status '" + status.asString() + "'", ex);
        }
    }

    private Optional<ListenerCommand> skip(ConsumerRecord<String, String> record, String reason, Exception cause) {
        log.warn("Skipping invalid control message (topic={} partition={} offset={} key={}): {}",
                record.topic(), record.partition(), record.offset(), record.key(), reason, cause);
        return Optional.empty();
    }
}
