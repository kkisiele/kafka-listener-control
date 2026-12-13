package com.example.kafkademo.control;

import java.util.Map;

/**
 * Where the desired listener states come from. Phase 1: configuration properties.
 * Phase 2: the compacted control topic.
 */
public interface ListenerStateSource {

    /** Latest known state per listener id. Listeners that are absent keep their default auto-startup. */
    Map<String, ListenerStatus> loadStates();
}
