package pe.ms4m.kafka.etl.metrics.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ReceivedEvent {
    private String eventType;  // "RECEIVED"
    private String microservice;
    private String topic;
    private Long timestamp;
}