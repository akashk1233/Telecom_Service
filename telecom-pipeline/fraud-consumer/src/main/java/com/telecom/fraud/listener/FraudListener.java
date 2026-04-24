package com.telecom.fraud.listener;

import com.telecom.model.FraudAlert;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class FraudListener {

    private final Map<String, List<FraudAlert>> subscriberAlerts = new ConcurrentHashMap<>();
    private volatile long totalAlertsProcessed = 0;

    @KafkaListener(
            topics = "fraud-alerts",
            groupId = "fraud-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void processFraudAlert(FraudAlert alert) {
        try {
            log.warn("🚨 FRAUD ALERT DETECTED 🚨");
            log.warn("Subscriber: {}", alert.getSubscriberId());
            log.warn("Alert Type: {}", alert.getAlertType());
            log.warn("Risk Score: {}", alert.getRiskScore());
            log.warn("Event Count: {}", alert.getEventCount());
            log.warn("Total Usage: {}", alert.getTotalUsage());
            log.warn("Description: {}", alert.getDescription());
            log.warn("Window: {} - {}", alert.getWindowStart(), alert.getWindowEnd());
            log.warn("Alert Time: {}", alert.getAlertGeneratedAt());

            subscriberAlerts.computeIfAbsent(alert.getSubscriberId(), k -> new ArrayList<>()).add(alert);
            totalAlertsProcessed++;

            // Take action on high risk alerts
            if (alert.getRiskScore() > 0.8) {
                log.error("⛔ HIGH RISK ALERT - Potential fraudulent activity for subscriber: {}", alert.getSubscriberId());
                triggerFraudResponse(alert);
            }

        } catch (Exception e) {
            log.error("Error processing fraud alert", e);
        }
    }

    private void triggerFraudResponse(FraudAlert alert) {
        // Placeholder for actual fraud response actions
        // e.g., blocking account, notifying customer support, etc.
        log.error("Triggering fraud response for subscriber: {}", alert.getSubscriberId());
    }

    public Map<String, Object> getFraudSummary() {
        Map<String, Object> summary = new HashMap<>();
        summary.put("totalAlertsProcessed", totalAlertsProcessed);
        summary.put("subscribersWithAlerts", subscriberAlerts.size());

        List<String> highRiskSubscribers = new ArrayList<>();
        subscriberAlerts.forEach((subscriber, alerts) -> {
            if (alerts.stream().anyMatch(a -> a.getRiskScore() > 0.8)) {
                highRiskSubscribers.add(subscriber);
            }
        });

        summary.put("highRiskSubscribers", highRiskSubscribers);
        summary.put("alertDistribution", subscriberAlerts.entrySet().stream()
                .collect(java.util.stream.Collectors.toMap(
                        Map.Entry::getKey,
                        e -> e.getValue().size()
                )));

        return summary;
    }

    public List<FraudAlert> getRecentAlerts(int limit) {
        List<FraudAlert> allAlerts = new ArrayList<>();
        subscriberAlerts.values().forEach(allAlerts::addAll);
        allAlerts.sort(Comparator.comparingLong(FraudAlert::getAlertGeneratedAt).reversed());
        return allAlerts.stream().limit(limit).toList();
    }

    public List<FraudAlert> getSubscriberAlerts(String subscriberId) {
        return subscriberAlerts.getOrDefault(subscriberId, new ArrayList<>());
    }
}
