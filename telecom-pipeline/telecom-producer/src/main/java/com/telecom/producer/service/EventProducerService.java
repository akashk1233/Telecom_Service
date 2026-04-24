package com.telecom.producer.service;

import com.telecom.model.TelecomEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Service;

import java.util.*;

@Slf4j
@Service
public class EventProducerService {

    private final KafkaTemplate<String, TelecomEvent> kafkaTemplate;
    private final Random random = new Random();
    
    private static final String[] EVENT_TYPES = {"CALL", "SMS", "DATA"};
    private static final String[] LOCATIONS = {"NYC", "LA", "Chicago", "Houston", "Phoenix", "Miami", "Boston", "Seattle"};
    private static final String TOPIC = "telecom-events";

    public EventProducerService(KafkaTemplate<String, TelecomEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    // public void sendEvent(TelecomEvent event) {
    //     String subscriberId = event.getSubscriberId();
        
    //     Message<TelecomEvent> message = MessageBuilder
    //             .withPayload(event)
    //             .setHeader(KafkaHeaders.TOPIC, TOPIC)
    //             .setHeader(KafkaHeaders.MESSAGE_KEY, subscriberId)
    //             .build();

    //     kafkaTemplate.send(message)
    //             .whenComplete((result, ex) -> {
    //                 if (ex != null) {
    //                     log.error("Failed to send event for subscriber {}: {}", subscriberId, ex.getMessage());
    //                 } else {
    //                     log.info("Event sent for subscriber {} to partition {} with offset {}",
    //                             subscriberId,
    //                             result.getRecordMetadata().partition(),
    //                             result.getRecordMetadata().offset());
    //                 }
    //             });
    // }
    public void sendEvent(TelecomEvent event) {
    String subscriberId = event.getSubscriberId();
    
    kafkaTemplate.send(TOPIC, subscriberId, event)
        .whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to send event for subscriber {}: {}", subscriberId, ex.getMessage());
            } else {
                log.info("Event sent for subscriber {} to partition {} with offset {}",
                        subscriberId,
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
}

    public void sendRandomEvent() {
        String subscriberId = generateSubscriberId();
        String deviceId = generateDeviceId();
        String eventType = EVENT_TYPES[random.nextInt(EVENT_TYPES.length)];
        String location = LOCATIONS[random.nextInt(LOCATIONS.length)];
        long usage = generateUsage(eventType);
        long timestamp = System.currentTimeMillis();

        TelecomEvent event = new TelecomEvent(
                subscriberId,
                deviceId,
                eventType,
                timestamp,
                location,
                usage
        );

        sendEvent(event);
    }

    public void sendBatchEvents(int count) {
        for (int i = 0; i < count; i++) {
            sendRandomEvent();
            try {
                Thread.sleep(100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    public void sendHighFrequencyEvents(String subscriberId, int count) {
        for (int i = 0; i < count; i++) {
            String deviceId = generateDeviceId();
            String eventType = EVENT_TYPES[random.nextInt(EVENT_TYPES.length)];
            String location = LOCATIONS[random.nextInt(LOCATIONS.length)];
            long usage = generateUsage(eventType);
            long timestamp = System.currentTimeMillis();

            TelecomEvent event = new TelecomEvent(
                    subscriberId,
                    deviceId,
                    eventType,
                    timestamp,
                    location,
                    usage
            );

            sendEvent(event);

            try {
                Thread.sleep(50); // Short delay for high-frequency pattern
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    private String generateSubscriberId() {
        return "SUB_" + (1000 + random.nextInt(9000));
    }

    private String generateDeviceId() {
        return "DEV_" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }

    private long generateUsage(String eventType) {
        return switch (eventType) {
            case "CALL" -> 30 + random.nextInt(600); // 30-630 seconds
            case "SMS" -> 1; // 1 unit
            case "DATA" -> 10 + random.nextInt(500); // 10-510 MB
            default -> 0;
        };
    }
}
