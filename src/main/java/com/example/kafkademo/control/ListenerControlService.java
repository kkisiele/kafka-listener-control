package com.example.kafkademo.control;

import java.util.Set;
import java.util.TreeSet;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Service;

/**
 * Starts and stops {@code @KafkaListener} containers by listener id.
 * Called by {@link ListenerControlConsumer} (and read by the REST controller).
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
     * Sets the desired state of a listener, idempotently. Before the registry has started the containers (the
     * startup replay) it only records whether the listener should start with the app, so nothing starts early;
     * afterwards it also starts or stops the container right away.
     * <p>
     * Unknown listener ids are skipped with a warning (listeners may be renamed or removed; stale commands must
     * not stop the app from starting).
     */
    public synchronized void setState(String listenerId, ListenerStatus status) {
        MessageListenerContainer container = registry.getListenerContainer(listenerId);
        if (container == null) {
            log.warn("Skipping {} for unknown listener '{}'", status, listenerId);
            return;
        }
        log.info("Setting listener '{}' to {} ({})", listenerId, status,
                registry.isRunning() ? "listeners are running, applying now" : "listeners not started yet, applies at startup");
        container.setAutoStartup(status == ListenerStatus.STARTED);
        if (registry.isRunning()) {
            if (status == ListenerStatus.STARTED && !container.isRunning()) {
                container.start();
            } else if (status == ListenerStatus.STOPPED && container.isRunning()) {
                container.stop();
            }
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
