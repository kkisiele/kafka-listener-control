package com.example.kafkademo.control;

import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

/**
 * Runs before the listener registry (phase Integer.MAX_VALUE) starts the containers, so the desired
 * states are in place before any listener starts. Then it keeps following the control topic.
 */
@Component
public class ListenerControlLifecycle implements SmartLifecycle {

    private final TopicListenerStateSource stateSource;
    private final ListenerControlService service;
    private final ControlTopicWatcher watcher;
    private volatile boolean running;

    public ListenerControlLifecycle(TopicListenerStateSource stateSource, ListenerControlService service,
                                    ControlTopicWatcher watcher) {
        this.stateSource = stateSource;
        this.service = service;
        this.watcher = watcher;
    }

    @Override
    public void start() {
        TopicListenerStateSource.Snapshot snapshot = stateSource.load();
        service.applyBeforeStart(snapshot.states());
        watcher.start(snapshot.endOffsets());
        running = true;
    }

    @Override
    public void stop() {
        watcher.stop();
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
