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
    private Long topics;
    private Long topicsDlt;
    private Long msgReceived;
    private Long msgSuccess;
    private Long msgDLT;
    private Long msgDLQRemaining;
    private Long msgReprocessedSuccessfully;
    private Long msgPending;
    private Double successRate;
    private Boolean reprocessing;
    private Long lastMessageTimestamp;
}