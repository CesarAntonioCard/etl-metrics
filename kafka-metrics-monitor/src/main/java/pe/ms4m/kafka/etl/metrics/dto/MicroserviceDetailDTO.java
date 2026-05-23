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
    private Long totalMessagesReceived;
    private Long totalMessagesSuccessfullyProcessed;
    private Long totalMessagesPendingProcessing;
    private Long totalMessagesDLQ;
    private Integer totalTopicsReceived;
    private Integer totalTopicsDLQ;
    private Double overallSuccessRate;
    private List<TopicDetailDTO> topicsDLQ;
}