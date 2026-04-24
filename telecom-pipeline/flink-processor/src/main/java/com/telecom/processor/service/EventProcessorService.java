package com.telecom.processor.service;

import com.telecom.model.FraudAlert;
import com.telecom.model.ProcessedEvent;
import com.telecom.model.TelecomEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class EventProcessorService {

    private final KafkaTemplate<String, ProcessedEvent> processedEventKafkaTemplate;
    private final KafkaTemplate<String, FraudAlert> fraudAlertKafkaTemplate;

    // Store events in 5-minute windows keyed by subscriber and window timestamp
    private final Map<String, Map<Long, List<TelecomEvent>>> eventWindows = new ConcurrentHashMap<>();
    private final long WINDOW_SIZE_MILLIS = 5 * 60 * 1000; // 5 minutes

    public EventProcessorService(KafkaTemplate<String, ProcessedEvent> processedEventKafkaTemplate,
                                 KafkaTemplate<String, FraudAlert> fraudAlertKafkaTemplate) {
        this.processedEventKafkaTemplate = processedEventKafkaTemplate;
        this.fraudAlertKafkaTemplate = fraudAlertKafkaTemplate;
    }

    /**
     * Process incoming telecom event
     */
    public void processEvent(TelecomEvent event) {
        String subscriberId = event.getSubscriberId();
        long eventTime = event.getTimestamp();
        long windowStart = getWindowStart(eventTime);

        log.debug("Processing event for subscriber: {}, timestamp: {}, windowStart: {}", 
                subscriberId, eventTime, windowStart);

        // Add event to the appropriate window
        eventWindows
            .computeIfAbsent(subscriberId, k -> new ConcurrentHashMap<>())
            .computeIfAbsent(windowStart, k -> Collections.synchronizedList(new ArrayList<>()))
            .add(event);
    }

    /**
     * Process completed windows (called every 5 seconds to check for completed windows)
     */
    public synchronized void processCompletedWindows() {
        long currentTime = System.currentTimeMillis();
        long cutoffTime = currentTime - WINDOW_SIZE_MILLIS;

        for (String subscriberId : new ArrayList<>(eventWindows.keySet())) {
            Map<Long, List<TelecomEvent>> windows = eventWindows.get(subscriberId);
            
            for (Long windowStart : new ArrayList<>(windows.keySet())) {
                // If window is old enough (past its 5-minute duration + 10 second buffer), process it
                if (windowStart < cutoffTime) {
                    List<TelecomEvent> events = windows.remove(windowStart);
                    
                    if (!events.isEmpty()) {
                        processWindow(subscriberId, windowStart, events);
                    }
                }
            }

            // Clean up empty subscriber maps
            if (windows.isEmpty()) {
                eventWindows.remove(subscriberId);
            }
        }
    }

    /**
     * Process a completed window of events
     */
    private void processWindow(String subscriberId, long windowStart, List<TelecomEvent> events) {
        long windowEnd = windowStart + WINDOW_SIZE_MILLIS;

        // Calculate aggregations
        long totalUsage = events.stream().mapToLong(TelecomEvent::getUsage).sum();
        double averageUsage = (double) totalUsage / events.size();
        int eventCount = events.size();

        log.info("Aggregating window for subscriber {}: eventCount={}, totalUsage={}, avgUsage={}",
                subscriberId, eventCount, totalUsage, averageUsage);

        // Create processed event
        ProcessedEvent processedEvent = new ProcessedEvent();
        processedEvent.setSubscriberId(subscriberId);
        processedEvent.setTotalUsage(totalUsage);
        processedEvent.setEventCount(eventCount);
        processedEvent.setWindowStart(windowStart);
        processedEvent.setWindowEnd(windowEnd);
        processedEvent.setAverageUsage(averageUsage);
        processedEvent.setProcessedAt(System.currentTimeMillis());

        // Send to processed-events topic
        processedEventKafkaTemplate.send("processed-events", subscriberId, processedEvent);

        log.info("Published ProcessedEvent for subscriber: {}", subscriberId);

        // Check for fraud patterns
        checkFraudPatterns(processedEvent);
    }

    /**
     * Detect fraud based on processed event
     */
    private void checkFraudPatterns(ProcessedEvent processedEvent) {
        // Fraud criteria:
        // 1. High frequency: more than 50 events in 5 minutes
        // 2. Unusual usage: average usage > 200

        if (processedEvent.getEventCount() > 50 || processedEvent.getAverageUsage() > 200) {
            FraudAlert alert = new FraudAlert();
            alert.setSubscriberId(processedEvent.getSubscriberId());
            alert.setEventCount(processedEvent.getEventCount());
            alert.setTotalUsage(processedEvent.getTotalUsage());
            alert.setWindowStart(processedEvent.getWindowStart());
            alert.setWindowEnd(processedEvent.getWindowEnd());
            alert.setAlertGeneratedAt(System.currentTimeMillis());

            if (processedEvent.getEventCount() > 50) {
                alert.setAlertType("HIGH_FREQUENCY");
                alert.setRiskScore(Math.min(1.0, processedEvent.getEventCount() / 100.0));
                alert.setDescription("High frequency events detected: " + processedEvent.getEventCount() + " events in window");
            } else {
                alert.setAlertType("UNUSUAL_USAGE");
                alert.setRiskScore(Math.min(1.0, processedEvent.getAverageUsage() / 500.0));
                alert.setDescription("Unusual usage pattern detected: avg usage " + processedEvent.getAverageUsage());
            }

            // Send to fraud-alerts topic
            fraudAlertKafkaTemplate.send("fraud-alerts", processedEvent.getSubscriberId(), alert);

            log.warn("FRAUD ALERT: subscriber={}, alertType={}, riskScore={}, description={}",
                    alert.getSubscriberId(), alert.getAlertType(), alert.getRiskScore(), alert.getDescription());
        }
    }

    /**
     * Get the window start time for a given timestamp
     */
    private long getWindowStart(long timestamp) {
        return (timestamp / WINDOW_SIZE_MILLIS) * WINDOW_SIZE_MILLIS;
    }
}
