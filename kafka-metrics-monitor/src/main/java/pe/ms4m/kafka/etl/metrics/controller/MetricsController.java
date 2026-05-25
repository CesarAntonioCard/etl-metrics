package pe.ms4m.kafka.etl.metrics.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pe.ms4m.kafka.etl.metrics.dto.GlobalMetricsDTO;
import pe.ms4m.kafka.etl.metrics.dto.MicroserviceDetailDTO;
import pe.ms4m.kafka.etl.metrics.dto.ResponseTopicsDTO;
import pe.ms4m.kafka.etl.metrics.dto.TopicMetricsDTO;
import pe.ms4m.kafka.etl.metrics.service.DltReprocessService;
import pe.ms4m.kafka.etl.metrics.service.MetricsQueryService;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

@RestController
@RequestMapping("/metrics")
@RequiredArgsConstructor
@Slf4j
public class MetricsController {

    private final MetricsQueryService metricsQueryService;
    private final DltReprocessService dltReprocessService;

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
    public ResponseEntity<ResponseTopicsDTO> getAllTopicsContainDLT(@RequestParam(name = "with-dlt", required = false) Boolean withtDlt) {
        ResponseTopicsDTO topics = Optional.ofNullable(withtDlt)
                .map(metricsQueryService::getAllTopicsByContainDLT)
                .orElseGet(metricsQueryService::getAllTopics);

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

    @DeleteMapping("/reset")
    public ResponseEntity<Map<String, String>> resetAllMetrics() {
        metricsQueryService.resetAllMetrics();
        Map<String, String> response = new HashMap<>();
        response.put("status", "success");
        response.put("message", "All metrics and DLT errors have been reset");
        response.put("timestamp", String.valueOf(System.currentTimeMillis()));

        log.warn("ALL METRICS HAVE BEEN RESET via API");
        return ResponseEntity.ok(response);
    }

    @PostMapping("/dlt/reprocess/{id}")
    public ResponseEntity<Map<String, Object>> reprocessById(@PathVariable Long id) throws JsonProcessingException, ClassNotFoundException {

        dltReprocessService.reprocess(id);

        Map<String, Object> response = new HashMap<>();
        response.put("status", "success");
        response.put("message", "DLT error has been reprocessed");
        response.put("timestamp", String.valueOf(System.currentTimeMillis()));

        log.warn("DLT ERROR REPROCESSED via API");
        return ResponseEntity.ok(response);
    }
}