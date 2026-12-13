package com.example.kafkademo.control;

/** A parsed control message addressed to this app: set {@code listenerId} to {@code status}. */
public record ListenerCommand(String listenerId, ListenerStatus status) {
}
