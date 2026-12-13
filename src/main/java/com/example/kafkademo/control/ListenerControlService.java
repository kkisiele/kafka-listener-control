package com.example.kafkademo.control;

import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

/**
 * Starts and stops {@code @KafkaListener} containers by listener id.
 * Reusable: phase 1 calls it from {@link ListenerControlLifecycle}, phase 2 from the control-topic consumer.
 */
@Service
public class ListenerControlService {

    private static final Logger log = LoggerFactory.getLogger(ListenerControlService.class);
    private static final String GENERATED_ID_PREFIX = "org.springframework.kafka.KafkaListenerEndpointContainer#";

    private final KafkaListenerEndpointRegistry registry;

    public ListenerControlService(KafkaListenerEndpointRegistry registry) {
        this.registry = registry;
    }

    /** Ids of the listeners that can be controlled (explicit ids only). */
    public Set<String> controllableListenerIds() {
        Set<String> ids = new TreeSet<>();
        for (String id : registry.getListenerContainerIds()) {
            if (id.startsWith(GENERATED_ID_PREFIX)) {
                log.warn("Listener '{}' has no explicit id and cannot be controlled; set @KafkaListener(id = ...)", id);
            } else {
                ids.add(id);
            }
        }
        return ids;
    }

    /**
     * Must be called before the registry starts the containers. Overrides each container's auto-startup with
     * the given state; listeners that are not in the map keep their configured auto-startup. Entries for
     * listener ids that no longer exist are skipped with a warning.
     */
    public void applyBeforeStart(Map<String, ListenerStatus> states) {
        Set<String> controllable = controllableListenerIds();
        states.forEach((id, status) -> {
            if (!controllable.contains(id)) {
                // Listeners may be renamed or removed; stale entries must not stop the app from starting.
                log.warn("Skipping state {} for unknown listener '{}' (known listeners: {})", status, id, controllable);
                return;
            }
            container(id).setAutoStartup(status == ListenerStatus.STARTED);
            log.info("Listener '{}' will be {} at startup", id, status);
        });
    }

    /** Starts or stops a listener at runtime. Idempotent. */
    public synchronized void apply(String listenerId, ListenerStatus status) {
        MessageListenerContainer container = container(listenerId);
        // Also remember the desired state, in case the registry has not started the containers yet.
        container.setAutoStartup(status == ListenerStatus.STARTED);
        if (status == ListenerStatus.STARTED && !container.isRunning()) {
            container.start();
            log.info("Listener '{}' started", listenerId);
        } else if (status == ListenerStatus.STOPPED && container.isRunning()) {
            container.stop();
            log.info("Listener '{}' stopped", listenerId);
        }
    }

    public ListenerStatus currentStatus(String listenerId) {
        return container(listenerId).isRunning() ? ListenerStatus.STARTED : ListenerStatus.STOPPED;
    }

    private MessageListenerContainer container(String listenerId) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container == null) {
            throw new IllegalArgumentException("Unknown listener id '" + listenerId + "'");
        }
        return container;
    }
}
