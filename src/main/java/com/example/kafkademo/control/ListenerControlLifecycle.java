package com.example.kafkademo.control;

import java.util.Map;

import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Runs before the listener registry (phase Integer.MAX_VALUE) starts the containers, so the desired
 * states are in place before any listener starts.
 */
@Component
public class ListenerControlLifecycle implements SmartLifecycle {

    private final ListenerStateSource stateSource;
    private final ListenerControlService service;
    private volatile boolean running;

    public ListenerControlLifecycle(ListenerStateSource stateSource, ListenerControlService service) {
        this.stateSource = stateSource;
        this.service = service;
    }

    @Override
    public void start() {
        // Hardcoded for now: demo-listener-a never starts (the state source below can still add more).
        service.applyBeforeStart(Map.of("demo-listener-a", ListenerStatus.STOPPED));
        service.applyBeforeStart(Map.of("demo-listener-b", ListenerStatus.STOPPED));
        service.applyBeforeStart(stateSource.loadStates());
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
        return Integer.MAX_VALUE - 1000;
    }
}
