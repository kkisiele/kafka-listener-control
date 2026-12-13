package com.example.kafkademo.control;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Dev aid. POST does not touch the listeners directly: it publishes a command to the control topic,
 * and {@link ListenerControlConsumer} (in every instance of this app) applies it.
 */
@RestController
public class ListenerControlController {

    private final ListenerControlService service;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final String topic;
    private final String appName;

    public ListenerControlController(ListenerControlService service, KafkaTemplate<String, String> kafkaTemplate,
                                     @Value("${demo.listener-control.topic}") String topic,
                                     @Value("${spring.application.name}") String appName) {
        this.service = service;
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
        this.appName = appName;
    }

    // curl localhost:8080/listeners
    @GetMapping("/listeners")
    public Map<String, ListenerStatus> list() {
        Map<String, ListenerStatus> result = new TreeMap<>();
        service.controllableListenerIds().forEach(id -> result.put(id, service.currentStatus(id)));
        return result;
    }

    // curl -X POST localhost:8080/listeners/demo-listener-b/STARTED
    @PostMapping("/listeners/{id}/{status}")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public String publish(@PathVariable String id, @PathVariable ListenerStatus status) {
        if (!service.controllableListenerIds().contains(id)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown listener id '" + id + "'");
        }
        String key = appName + ":listener:" + id;
        kafkaTemplate.send(topic, key, "{\"status\":\"" + status + "\"}").orTimeout(10, TimeUnit.SECONDS).join();
        return "published " + status + " for " + key + " to " + topic;
    }
}
