package com.etl.metrics.dto.reprocess;

import jakarta.validation.constraints.NotBlank;
import lombok.Data;
import java.util.List;

@Data
public class ReprocessRequestType {
    @NotBlank(message = "Reprocess type is required (IDS, TOPIC, MICROSERVICE, ALL)")
    private String type;
    private String name;
    private List<Long> ids;
    
    // Filters for ALL type to reprocess only filtered items
    private String topic;
    private String microservice;
    private String status;
    private String errorType;
    private String search;
    private String targetTopicType;
    private String customHeaderType;
    private java.util.Map<Long, String> customPayloads;
}