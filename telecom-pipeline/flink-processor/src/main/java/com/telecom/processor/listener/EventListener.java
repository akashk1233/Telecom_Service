package com.telecom.processor.listener;

import com.telecom.model.TelecomEvent;
import com.telecom.processor.service.EventProcessorService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Slf4j
@Service
public class EventListener {

    private final EventProcessorService eventProcessorService;

    public EventListener(EventProcessorService eventProcessorService) {
        this.eventProcessorService = eventProcessorService;
    }

    /**
     * Listen to telecom-events topic and process each event
     */
    @KafkaListener(
            topics = "telecom-events",
            groupId = "event-processor-group"
    )
    public void consumeTelecomEvent(TelecomEvent event) {
        try {
            log.debug("Received event: subscriber={}, type={}, usage={}",
                    event.getSubscriberId(), event.getEventType(), event.getUsage());

            eventProcessorService.processEvent(event);

        } catch (Exception e) {
            log.error("Error processing telecom event", e);
        }
    }

    /**
     * Periodically check and process completed windows
     * Runs every 5 seconds to ensure timely processing
     */
    @Scheduled(fixedDelay = 5000)
    public void processCompletedWindows() {
        try {
            eventProcessorService.processCompletedWindows();
        } catch (Exception e) {
            log.error("Error processing completed windows", e);
        }
    }
}
