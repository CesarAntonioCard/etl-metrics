package pe.ms4m.kafka.etl.metrics.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pe.ms4m.kafka.etl.metrics.dto.*;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.BatchReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessRequestType;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusBatchResponse;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.service.DltReprocessService;
import pe.ms4m.kafka.etl.metrics.service.MetricsQueryService;

import java.util.List;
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
    public ResponseEntity<ApiResponse<Void>> getStatusDLTMessages() {
        metricsQueryService.resetAllMetrics();
        ApiResponse<Void> response = ApiResponse.success(null, "All metrics and DLT errors have been reset");
        log.warn("ALL METRICS HAVE BEEN RESET via API");
        return ResponseEntity.ok(response);
    }

    /**
     * Get reprocess status for multiple DLT errors by IDs with summary and filter
     * POST /metrics/dlt/status/batch?onlySuccess=true
     * POST /metrics/dlt/status/batch?onlySuccess=false
     */
    @PostMapping("/dlt/status/batch")
    public ResponseEntity<ApiResponse<DltStatusBatchResponse>> getDltStatusBatch(
            @RequestBody List<Long> ids,
            @RequestParam(required = false) Boolean onlySuccess) {

        if (ids == null || ids.isEmpty()) {
            ApiResponse<DltStatusBatchResponse> response = ApiResponse.error(
                    "List of IDs cannot be empty",
                    "EMPTY_REQUEST"
            );
            return ResponseEntity.badRequest().body(response);
        }

        DltStatusBatchResponse result = metricsQueryService.getDltStatusBatch(ids, onlySuccess);

        if (result.getTotal() == 0) {
            return ResponseEntity.ok(ApiResponse.success(
                    result,
                    "No DLT errors found for the provided IDs"
            ));
        }

        return ResponseEntity.ok(ApiResponse.success(result));
    }

    @PostMapping("/dlt/reprocess/{id}")
    public ResponseEntity<ApiResponse<ReprocessResult>> reprocessById(@PathVariable Long id) throws JsonProcessingException, ClassNotFoundException {

        ApiResponse<ReprocessResult> response = dltReprocessService.reprocess(id);

        if (response.isSuccess()) {
            log.warn("DLT ERROR REPROCESSED via API - id: {}", id);
            return ResponseEntity.ok(response);
        }

        // Map errorCode to HTTP status
        HttpStatus status = switch (response.getErrorCode()) {
            case "DLT_NOT_FOUND" -> HttpStatus.NOT_FOUND;
            case "ALREADY_REPROCESSED" -> HttpStatus.CONFLICT;
            case "INVALID_DATA" -> HttpStatus.BAD_REQUEST;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };

        return ResponseEntity.status(status).body(response);
    }

    /**
     * Reprocess multiple DLT errors by IDs
     * POST /metrics/dlt/reprocess/batch
     */
    @PostMapping("/dlt/reprocess/batch")
    public ResponseEntity<ApiResponse<BatchReprocessResult>> reprocessDynamic(@RequestBody ReprocessRequestType request) throws JsonProcessingException, ClassNotFoundException {

        //{
        //    "type": "IDS",
        //    "ids": [123, 456, 789]
        //}
        //{
        //    "type": "TOPIC",
        //    "name": "topic-name"
        //}
        //{
        //    "type": "MICROSERVICE",
        //    "name": "microservice-name"
        //}
        //{
        //    "type": "ALL"
        //}


        if (request == null || request.getType() == null || request.getType().isEmpty()) {
            ApiResponse<BatchReprocessResult> errorResponse = ApiResponse.error(
                    "Reprocess type is required (IDS, TOPIC, MICROSERVICE, ALL)",
                    "INVALID_REQUEST");
            return ResponseEntity.badRequest().body(errorResponse);
        }

        ApiResponse<BatchReprocessResult> response = dltReprocessService.reprocessDynamic(request);

        log.warn("DYNAMIC DLT REPROCESS - type: {}, total: {}, success: {}, failed: {}",
                request.getType(),
                response.getData() != null ? response.getData().getTotal() : 0,
                response.getData() != null ? response.getData().getSuccessCount() : 0,
                response.getData() != null ? response.getData().getFailedCount() : 0);

        return ResponseEntity.ok(response);
    }
}