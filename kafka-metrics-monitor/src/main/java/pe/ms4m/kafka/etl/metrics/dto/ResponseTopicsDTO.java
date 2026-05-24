package pe.ms4m.kafka.etl.metrics.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ResponseTopicsDTO {
    private Integer total;
    private List<TopicMetricsDTO> topics;
}

