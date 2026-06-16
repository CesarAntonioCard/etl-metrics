package pe.ms4m.kafka.etl.metrics.dto.statusdlt;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DltStatusDTO {
    private Long dltId;
    private String topic;
    private String microservice;
    private String controlSenseId;
    private boolean reprocessed;
    private boolean reprocessedSuccessfully;
    private int reprocessCount;
    private String lastReprocessResult;
    private LocalDateTime lastReprocessedAt;
    private String originalValue;
    private String errorType;
    private String errorMessage;
    private String originalTypeHeaderId;
}