package pe.ms4m.kafka.etl.metrics.dto.reprocess;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class BatchReprocessResult {
    private int total;
    private int successCount;
    private int failedCount;
    private List<ReprocessResult> successes;
    private List<ReprocessError> errors;
}