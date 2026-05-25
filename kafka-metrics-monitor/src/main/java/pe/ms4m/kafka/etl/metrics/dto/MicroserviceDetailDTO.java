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
public class MicroserviceDetailDTO {
    private String ms;
    private Long timestamp;
    private Long totalMsgReceived;
    private Long totalMsgSuccessfullyProcessed;
    private Long totalMsgPendingProcessing;
    private Long totalMsgDLQ;
    private Long totalMsgDLQRemaining;
    private Long totalMsgReprocessedSuccessfully;
    private Integer totalTopicsReceived;
    private Integer totalTopicsDLQ;
    private Double overallSuccessRate;
    private List<TopicDetailDTO> topicsDLQ;
}