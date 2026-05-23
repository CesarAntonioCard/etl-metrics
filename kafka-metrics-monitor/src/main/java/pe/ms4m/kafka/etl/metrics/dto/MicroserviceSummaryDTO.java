package pe.ms4m.kafka.etl.metrics.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class MicroserviceSummaryDTO {
    private String ms;
    private Long received;
    private Long success;
    private Long dlt;
    private Long pending;
    private Double successRate;
}