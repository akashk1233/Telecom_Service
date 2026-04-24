package com.telecom.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString
@EqualsAndHashCode
public class ProcessedEvent {
    
    @JsonProperty("subscriberId")
    private String subscriberId;
    
    @JsonProperty("totalUsage")
    private long totalUsage;
    
    @JsonProperty("eventCount")
    private int eventCount;
    
    @JsonProperty("windowStart")
    private long windowStart;
    
    @JsonProperty("windowEnd")
    private long windowEnd;
    
    @JsonProperty("averageUsage")
    private double averageUsage;
    
    @JsonProperty("processedAt")
    private long processedAt;
}
