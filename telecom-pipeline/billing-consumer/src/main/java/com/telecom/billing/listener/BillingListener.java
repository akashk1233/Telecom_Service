package com.telecom.billing.listener;

import com.telecom.model.ProcessedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Service
public class BillingListener {

    private final Map<String, Long> subscriberBilling = new HashMap<>();

    @KafkaListener(
            topics = "processed-events",
            groupId = "billing-consumer-group"
            // containerFactory = "kafkaListenerContainerFactory"
    )
    public void processProcessedEvent(ProcessedEvent event) {
        try {
            log.info("Billing Service received event: subscriber={}, totalUsage={}, windowEnd={}",
                    event.getSubscriberId(), event.getTotalUsage(), event.getWindowEnd());

            // Calculate billing based on usage
            long billedAmount = calculateBilling(event.getSubscriberId(), event.getTotalUsage());

            subscriberBilling.put(event.getSubscriberId(),
                    subscriberBilling.getOrDefault(event.getSubscriberId(), 0L) + billedAmount);

            log.info("Billing calculated for subscriber {}: {} cents (total: {})",
                    event.getSubscriberId(), billedAmount,
                    subscriberBilling.get(event.getSubscriberId()));

        } catch (Exception e) {
            log.error("Error processing billing event", e);
        }
    }

    private long calculateBilling(String subscriberId, long totalUsage) {
        // Simple billing calculation
        return (totalUsage * 10); // 10 cents per unit
    }

    public Map<String, Long> getBillingReport() {
        return new HashMap<>(subscriberBilling);
    }
}
