package com.telecom.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString
@EqualsAndHashCode
public class FraudAlert {
    
    @JsonProperty("subscriberId")
    private String subscriberId;
    
    @JsonProperty("alertType")
    private String alertType; // HIGH_FREQUENCY, UNUSUAL_LOCATION, etc
    
    @JsonProperty("riskScore")
    private double riskScore; // 0.0 to 1.0
    
    @JsonProperty("eventCount")
    private int eventCount;
    
    @JsonProperty("totalUsage")
    private long totalUsage;
    
    @JsonProperty("windowStart")
    private long windowStart;
    
    @JsonProperty("windowEnd")
    private long windowEnd;
    
    @JsonProperty("alertGeneratedAt")
    private long alertGeneratedAt;
    
    @JsonProperty("description")
    private String description;
}
