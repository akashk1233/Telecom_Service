package com.telecom.producer.controller;

import com.telecom.producer.service.EventProducerService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@Slf4j
@RestController
@RequestMapping("/producer")
public class EventProducerController {

    private final EventProducerService eventProducerService;

    public EventProducerController(EventProducerService eventProducerService) {
        this.eventProducerService = eventProducerService;
    }

    @PostMapping("/single")
    public ResponseEntity<String> sendSingleEvent() {
        try {
            eventProducerService.sendRandomEvent();
            return ResponseEntity.ok("Event sent successfully");
        } catch (Exception e) {
            log.error("Error sending event", e);
            return ResponseEntity.status(500).body("Error: " + e.getMessage());
        }
    }

    @PostMapping("/batch")
    public ResponseEntity<String> sendBatchEvents(@RequestParam(defaultValue = "10") int count) {
        try {
            log.info("Sending batch of {} events", count);
            eventProducerService.sendBatchEvents(count);
            return ResponseEntity.ok("Batch of " + count + " events sent successfully");
        } catch (Exception e) {
            log.error("Error sending batch events", e);
            return ResponseEntity.status(500).body("Error: " + e.getMessage());
        }
    }

    @PostMapping("/high-frequency")
    public ResponseEntity<String> sendHighFrequencyEvents(
            @RequestParam String subscriberId,
            @RequestParam(defaultValue = "20") int count) {
        try {
            log.info("Sending {} high-frequency events for subscriber {}", count, subscriberId);
            eventProducerService.sendHighFrequencyEvents(subscriberId, count);
            return ResponseEntity.ok("High-frequency events sent successfully");
        } catch (Exception e) {
            log.error("Error sending high-frequency events", e);
            return ResponseEntity.status(500).body("Error: " + e.getMessage());
        }
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Telecom Producer is running");
    }
}
