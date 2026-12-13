package com.example.kafkademo;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class MessageController {

    private final DemoProducer producer;

    public MessageController(DemoProducer producer) {
        this.producer = producer;
    }

    // curl -X POST "localhost:8080/send?message=hello"
    @PostMapping("/send")
    public String send(@RequestParam String message) {
        producer.send("manual", message);
        return "sent: " + message;
    }
}
