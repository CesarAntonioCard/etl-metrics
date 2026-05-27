package pe.ms4m.kafka.etl.metrics.dto.statusdlt;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DltStatusBatchResponse {
    private int total;
    private int successCount;      // reprocessedSuccessfully = true
    private int pendingCount;      // reprocessedSuccessfully = false
    private List<DltStatusDTO> items;
}