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
public class GlobalMetricsDTO {
    private Long timestamp;
    private Long totalMsgReceived;
    private Long totalMsgSuccessfully;
    private Long totalMsgPendingProcessing;
    private Long totalMsgDLQ;
    private Long totalMsgDLQRemaining;
    private Long totalMsgReprocessedSuccessfully;
    private Integer totalMicroservices;
    private Integer totalTopicsReceived;
    private Integer totalTopicsDLQ;
    private Double overallSuccessRate;
    private List<MicroserviceSummaryDTO> microservices;
    private Long lastMessageTimestamp;
}