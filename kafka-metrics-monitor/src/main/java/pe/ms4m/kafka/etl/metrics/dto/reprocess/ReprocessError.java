package pe.ms4m.kafka.etl.metrics.dto.reprocess;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReprocessError {
    private Long dltId;
    private String errorMessage;
    private String errorCode;
}