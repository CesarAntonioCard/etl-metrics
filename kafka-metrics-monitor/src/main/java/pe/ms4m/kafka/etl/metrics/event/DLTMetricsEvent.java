package pe.ms4m.kafka.etl.metrics.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class DLTMetricsEvent {
    private String eventType;  // "DLT"
    private String microservice;
    private String topic;
    private Integer attempts;
    private String errorType;
    private String errorMessage;
    private String controlSenseId;
    private Long timestamp;
}