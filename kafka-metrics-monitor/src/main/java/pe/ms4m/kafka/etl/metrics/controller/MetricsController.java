package pe.ms4m.kafka.etl.metrics.controller;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pe.ms4m.kafka.etl.metrics.dto.GlobalMetricsDTO;
import pe.ms4m.kafka.etl.metrics.dto.MicroserviceDetailDTO;
import pe.ms4m.kafka.etl.metrics.dto.TopicMetricsDTO;
import pe.ms4m.kafka.etl.metrics.service.MetricsQueryService;

import java.util.List;

@RestController
@RequestMapping("/metrics")
@RequiredArgsConstructor
@Slf4j
public class MetricsController {

    private final MetricsQueryService metricsQueryService;

    /**
     * Global metrics view: summary of all microservices
     * GET /metrics/global
     */
    @GetMapping("/global")
    public ResponseEntity<GlobalMetricsDTO> getGlobalMetrics() {
        GlobalMetricsDTO metrics = metricsQueryService.getGlobalMetrics();
        return ResponseEntity.ok(metrics);
    }

    /**
     * List of microservices with summary (redirect to global that already includes the list)
     * GET /metrics/microservices
     */
    @GetMapping("/microservices")
    public ResponseEntity<GlobalMetricsDTO> getMicroservicesSummary() {
        GlobalMetricsDTO metrics = metricsQueryService.getGlobalMetrics();
        return ResponseEntity.ok(metrics);
    }

    /**
     * Detail of a specific microservice
     * GET /metrics/microservices/{microservice}
     */
    @GetMapping("/microservices/{microservice}")
    public ResponseEntity<MicroserviceDetailDTO> getMicroserviceDetail(
            @PathVariable("microservice") String microserviceName) {
        MicroserviceDetailDTO detail = metricsQueryService.getMicroserviceDetail(microserviceName);
        if (detail == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(detail);
    }

    /**
     * List of all topics (summary global)
     * GET /metrics/topics
     */
    @GetMapping("/topics")
    public ResponseEntity<List<TopicMetricsDTO>> getAllTopics() {
        List<TopicMetricsDTO> topics = metricsQueryService.getAllTopics();
        return ResponseEntity.ok(topics);
    }

    /**
     * Detail of a specific topic (all messages of error)
     * GET /metrics/topics/{topic}
     */
    @GetMapping("/topics/{topic}")
    public ResponseEntity<TopicMetricsDTO> getTopicMetrics(
            @PathVariable("topic") String topicName) {
        TopicMetricsDTO metrics = metricsQueryService.getTopicMetrics(topicName);
        if (metrics == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(metrics);
    }
}