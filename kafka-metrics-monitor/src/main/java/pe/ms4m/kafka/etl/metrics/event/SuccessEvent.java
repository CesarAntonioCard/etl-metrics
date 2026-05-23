package pe.ms4m.kafka.etl.metrics.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class SuccessEvent {
    private String eventType;  // "SUCCESS"
    private String microservice;
    private String topic;
    private Long processingTimeMs;
    private Long timestamp;
}