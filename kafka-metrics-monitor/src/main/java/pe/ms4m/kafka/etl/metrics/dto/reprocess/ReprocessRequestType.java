package pe.ms4m.kafka.etl.metrics.dto.reprocess;

import lombok.Data;
import java.util.List;

@Data
public class ReprocessRequestType {
    private String type; // IDS, TOPIC, MICROSERVICE, ALL
    private String name; // TOPIC, MICROSERVICE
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