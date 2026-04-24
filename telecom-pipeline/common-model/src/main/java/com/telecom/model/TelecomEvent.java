package com.telecom.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString
@EqualsAndHashCode
public class TelecomEvent {
    
    @JsonProperty("subscriberId")
    private String subscriberId;
    
    @JsonProperty("deviceId")
    private String deviceId;
    
    @JsonProperty("eventType")
    private String eventType; // CALL, SMS, DATA
    
    @JsonProperty("timestamp")
    private long timestamp;
    
    @JsonProperty("location")
    private String location;
    
    @JsonProperty("usage")
    private long usage; // duration in seconds or data in MB
    
    @JsonProperty("eventId")
    private String eventId;

    public TelecomEvent(String subscriberId, String deviceId, String eventType, 
                       long timestamp, String location, long usage) {
        this.subscriberId = subscriberId;
        this.deviceId = deviceId;
        this.eventType = eventType;
        this.timestamp = timestamp;
        this.location = location;
        this.usage = usage;
        this.eventId = generateEventId();
    }

    private String generateEventId() {
        return String.format("%s-%s-%d", subscriberId, deviceId, timestamp);
    }
}
