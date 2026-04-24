package com.telecom.analytics.listener;

import com.telecom.model.ProcessedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class AnalyticsListener {

    private final Map<String, List<ProcessedEvent>> subscriberEvents = new ConcurrentHashMap<>();
    private volatile long totalEventsProcessed = 0;

    @KafkaListener(
            topics = "processed-events",
            groupId = "analytics-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void processProcessedEvent(ProcessedEvent event) {
        try {
            log.info("Analytics Service received event: subscriber={}, totalUsage={}, eventCount={}, avgUsage={}",
                    event.getSubscriberId(), event.getTotalUsage(), event.getEventCount(), event.getAverageUsage());

            subscriberEvents.computeIfAbsent(event.getSubscriberId(), k -> new ArrayList<>()).add(event);
            totalEventsProcessed++;

            if (totalEventsProcessed % 10 == 0) {
                log.info("Analytics: Processed {} events from {} subscribers",
                        totalEventsProcessed, subscriberEvents.size());
            }

        } catch (Exception e) {
            log.error("Error processing analytics event", e);
        }
    }

    public Map<String, Object> getAnalyticsSummary() {
        Map<String, Object> summary = new HashMap<>();
        summary.put("totalEventsProcessed", totalEventsProcessed);
        summary.put("uniqueSubscribers", subscriberEvents.size());

        if (!subscriberEvents.isEmpty()) {
            long totalUsage = subscriberEvents.values().stream()
                    .flatMap(List::stream)
                    .mapToLong(ProcessedEvent::getTotalUsage)
                    .sum();

            double avgUsagePerSubscriber = subscriberEvents.values().stream()
                    .flatMap(List::stream)
                    .mapToDouble(ProcessedEvent::getAverageUsage)
                    .average()
                    .orElse(0.0);

            summary.put("totalUsage", totalUsage);
            summary.put("avgUsagePerSubscriber", avgUsagePerSubscriber);
        }

        return summary;
    }

    public List<Map<String, Object>> getSubscriberMetrics() {
        List<Map<String, Object>> metrics = new ArrayList<>();

        subscriberEvents.forEach((subscriber, events) -> {
            Map<String, Object> metric = new HashMap<>();
            metric.put("subscriberId", subscriber);
            metric.put("eventCount", events.size());
            metric.put("totalUsage", events.stream().mapToLong(ProcessedEvent::getTotalUsage).sum());
            metric.put("avgUsage", events.stream().mapToDouble(ProcessedEvent::getAverageUsage).average().orElse(0.0));
            metrics.add(metric);
        });

        return metrics;
    }
}
