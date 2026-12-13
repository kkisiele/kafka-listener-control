package com.example.kafkademo.control;

import java.util.Map;

import org.springframework.stereotype.Component;

/** Placeholder until phase 2 replaces it with a reader of the compacted control topic. */
@Component
public class EmptyListenerStateSource implements ListenerStateSource {

    @Override
    public Map<String, ListenerStatus> loadStates() {
        return Map.of();
    }
}
