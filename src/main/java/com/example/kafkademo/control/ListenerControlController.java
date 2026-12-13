package com.example.kafkademo.control;

import java.util.Map;
import java.util.TreeMap;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

/** Temporary dev aid to try runtime start/stop by hand until the control topic exists (phase 2). */
@RestController
public class ListenerControlController {

    private final ListenerControlService service;

    public ListenerControlController(ListenerControlService service) {
        this.service = service;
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
    public ListenerStatus apply(@PathVariable String id, @PathVariable ListenerStatus status) {
        service.apply(id, status);
        return service.currentStatus(id);
    }
}
