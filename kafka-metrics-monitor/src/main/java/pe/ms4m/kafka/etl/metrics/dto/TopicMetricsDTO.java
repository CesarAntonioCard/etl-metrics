package pe.ms4m.kafka.etl.metrics.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.List;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopicMetricsDTO {
    private String topic;
    private Long received;
    private Long success;
    private Long dlt;
    private Long pending;
    private Double successRate;
    private List<String> microservices;
    private Map<String, ErrorTypeDetailDTO> errorTypes;
}