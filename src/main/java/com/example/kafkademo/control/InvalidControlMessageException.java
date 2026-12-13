package com.example.kafkademo.control;

import org.apache.kafka.clients.consumer.ConsumerRecord;

public class InvalidControlMessageException extends RuntimeException {

    public InvalidControlMessageException(ConsumerRecord<String, String> record, String reason) {
        this(record, reason, null);
    }

    public InvalidControlMessageException(ConsumerRecord<String, String> record, String reason, Throwable cause) {
        super("Invalid control message (topic=%s partition=%d offset=%d key=%s): %s"
                .formatted(record.topic(), record.partition(), record.offset(), record.key(), reason), cause);
    }
}
