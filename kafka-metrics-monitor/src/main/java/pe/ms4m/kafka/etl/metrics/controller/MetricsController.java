package pe.ms4m.kafka.etl.metrics.controller;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.responses.ApiResponses;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import pe.ms4m.kafka.etl.metrics.dto.*;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.BatchReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessRequestType;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltPageResponseDTO;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusBatchResponse;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusDTO;
import pe.ms4m.kafka.etl.metrics.service.DltReprocessService;
import pe.ms4m.kafka.etl.metrics.service.MetricsQueryService;
import pe.ms4m.kafka.etl.metrics.service.SseService;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;
import pe.ms4m.kafka.etl.metrics.service.LevelRunsService;
import pe.ms4m.kafka.etl.metrics.entity.LevelEntity;
import pe.ms4m.kafka.etl.metrics.service.LevelService;

import java.util.List;
import java.util.Optional;

@RestController
@RequestMapping("/api/metrics")
@RequiredArgsConstructor
@CrossOrigin(origins = "*", allowedHeaders = "*", methods = {RequestMethod.GET, RequestMethod.POST, RequestMethod.DELETE, RequestMethod.PUT, RequestMethod.OPTIONS})
@Tag(name = "Metrics", description = "Endpoints for querying Kafka metrics")
@Slf4j
public class MetricsController {

    private final MetricsQueryService metricsQueryService;
    private final DltReprocessService dltReprocessService;
    private final SseService sseService;
    private final LevelRunsService levelRunsService;
    private final LevelService levelService;

    @GetMapping(value = "/sse", produces = org.springframework.http.MediaType.TEXT_EVENT_STREAM_VALUE)
    public org.springframework.web.servlet.mvc.method.annotation.SseEmitter subscribeSse() {
        return sseService.subscribe();
    }

    @GetMapping
    public void redirectToDashboard(jakarta.servlet.http.HttpServletRequest request, jakarta.servlet.http.HttpServletResponse response) throws java.io.IOException {
        response.sendRedirect(request.getContextPath() + "/index.html");
    }

    /**
     * Global metrics view: summary of all microservices
     * GET /metrics/global
     */
    @Operation(summary = "Get global metrics",
            description = "Returns summary of all microservices and topics")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = GlobalMetricsDTO.class))),
            @ApiResponse(responseCode = "500", description = "Internal error")
    })
    @GetMapping("/global")
    public ResponseEntity<GlobalMetricsDTO> getGlobalMetrics() {
        GlobalMetricsDTO metrics = metricsQueryService.getGlobalMetrics();
        return ResponseEntity.ok(metrics);
    }

    /**
     * Detail of a specific microservice
     * GET /metrics/microservices/{microservice}
     */
    @Operation(summary = "Get microservice detail",
            description = "Returns detailed metrics for a specific microservice")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = MicroserviceDetailDTO.class))),
            @ApiResponse(responseCode = "404", description = "Microservice not found")
    })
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
    @Operation(summary = "Get all topics",
            description = "Returns summary of all topics")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = ResponseTopicsDTO.class))),
            @ApiResponse(responseCode = "500", description = "Internal error")
    })
    @GetMapping("/topics")
    public ResponseEntity<ResponseTopicsDTO> getAllTopicsContainDLT(@RequestParam(name = "with-dlt", required = false) Boolean withDlt) {
        ResponseTopicsDTO topics = Optional.ofNullable(withDlt)
                .map(metricsQueryService::getAllTopicsByContainDLT)
                .orElseGet(metricsQueryService::getAllTopics);

        return ResponseEntity.ok(topics);
    }

    /**
     * Detail of a specific topic (all messages of error)
     * GET /metrics/topics/{topic}
     */
    @Operation(summary = "Get topic metrics",
            description = "Returns detailed metrics for a specific topic")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = TopicMetricsDTO.class))),
            @ApiResponse(responseCode = "404", description = "Topic not found")
    })
    @GetMapping("/topics/{topic}")
    public ResponseEntity<TopicMetricsDTO> getTopicMetrics(
            @PathVariable("topic") String topicName) {
        TopicMetricsDTO metrics = metricsQueryService.getTopicMetrics(topicName);
        if (metrics == null) {
            return ResponseEntity.notFound().build();
        }
        return ResponseEntity.ok(metrics);
    }

    @Operation(summary = "Reset all metrics",
            description = "Reset all metrics and DLT errors")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = ApiDtoResponse.class))),
            @ApiResponse(responseCode = "500", description = "Internal error")
    })
    @DeleteMapping("/reset")
    public ResponseEntity<ApiDtoResponse<Void>> getStatusDLTMessages() {
        metricsQueryService.resetAllMetrics();
        sseService.broadcast("reset", "all");
        ApiDtoResponse<Void> response = ApiDtoResponse.success(null, "All metrics and DLT errors have been reset");
        log.warn("ALL METRICS HAVE BEEN RESET via API");
        return ResponseEntity.ok(response);
    }

    /**
     * Get reprocess status for multiple DLT errors by IDs with summary and filter
     * POST /metrics/dlt/status/batch?onlySuccess=true
     * POST /metrics/dlt/status/batch?onlySuccess=false
     */
    @Operation(summary = "Get DLT reprocess status",
            description = "Returns reprocess status for multiple DLT errors by IDs with summary and filter")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = DltStatusBatchResponse.class))),
            @ApiResponse(responseCode = "400", description = "Invalid request")
    })
    @PostMapping("/dlt/status/batch")
    public ResponseEntity<ApiDtoResponse<DltStatusBatchResponse>> getDltStatusBatch(
            @RequestBody List<Long> ids,
            @RequestParam(required = false) Boolean onlySuccess) {

        if (ids == null || ids.isEmpty()) {
            ApiDtoResponse<DltStatusBatchResponse> response = ApiDtoResponse.error(
                    "List of IDs cannot be empty",
                    "EMPTY_REQUEST"
            );
            return ResponseEntity.badRequest().body(response);
        }

        DltStatusBatchResponse result = metricsQueryService.getDltStatusBatch(ids, onlySuccess);

        if (result.getTotal() == 0) {
            return ResponseEntity.ok(ApiDtoResponse.success(
                    result,
                    "No DLT errors found for the provided IDs"
            ));
        }

        return ResponseEntity.ok(ApiDtoResponse.success(result));
    }

    @Operation(summary = "Reprocess DLT error",
            description = "Reprocess a specific DLT error by ID")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = ReprocessResult.class))),
            @ApiResponse(responseCode = "400", description = "Invalid request"),
            @ApiResponse(responseCode = "404", description = "DLT not found")
    })
    @PostMapping("/dlt/reprocess/{id}")
    public ResponseEntity<ApiDtoResponse<ReprocessResult>> reprocessById(
            @PathVariable Long id,
            @RequestParam(name = "targetTopicType", required = false) String targetTopicType,
            @RequestParam(name = "customHeaderType", required = false) String customHeaderType,
            @RequestBody(required = false) String customPayload) throws JsonProcessingException, ClassNotFoundException {

        ApiDtoResponse<ReprocessResult> response = dltReprocessService.reprocess(id, targetTopicType, customHeaderType, customPayload);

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
    @Operation(summary = "Reprocess DLT errors (dynamic)",
            description = "Reprocess pending DLT errors by ID, topic, microservice, or all")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success",
                    content = @Content(schema = @Schema(implementation = BatchReprocessResult.class))),
            @ApiResponse(responseCode = "400", description = "Invalid request")
    })
    @PostMapping("/dlt/reprocess/batch")
    public ResponseEntity<ApiDtoResponse<BatchReprocessResult>> reprocessDynamic(@RequestBody ReprocessRequestType request) throws JsonProcessingException, ClassNotFoundException {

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
            ApiDtoResponse<BatchReprocessResult> errorResponse = ApiDtoResponse.error(
                    "Reprocess type is required (IDS, TOPIC, MICROSERVICE, ALL)",
                    "INVALID_REQUEST");
            return ResponseEntity.badRequest().body(errorResponse);
        }

        ApiDtoResponse<BatchReprocessResult> response = dltReprocessService.reprocessDynamic(request);

        log.warn("DYNAMIC DLT REPROCESS - type: {}, total: {}, success: {}, failed: {}",
                request.getType(),
                response.getData() != null ? response.getData().getTotal() : 0,
                response.getData() != null ? response.getData().getSuccessCount() : 0,
                response.getData() != null ? response.getData().getFailedCount() : 0);

        return ResponseEntity.ok(response);
    }

    /**
     * Get DLT errors list
     * GET /metrics/dlt/list
     */
    @Operation(summary = "Get DLT errors list",
            description = "Returns a list of all DLT errors, optionally filtered by topic or microservice")
    @ApiResponses(value = {
            @ApiResponse(responseCode = "200", description = "Success")
    })
    @GetMapping("/dlt/list")
    public ResponseEntity<ApiDtoResponse<DltPageResponseDTO>> getDltErrors(
            @RequestParam(required = false) String topic,
            @RequestParam(required = false, defaultValue = "INCLUDE") String topicMode,
            @RequestParam(required = false) String microservice,
            @RequestParam(required = false, defaultValue = "INCLUDE") String microserviceMode,
            @RequestParam(required = false) String status,
            @RequestParam(required = false, defaultValue = "INCLUDE") String statusMode,
            @RequestParam(required = false) String errorType,
            @RequestParam(required = false, defaultValue = "INCLUDE") String errorTypeMode,
            @RequestParam(required = false) String search,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "25") int size,
            @RequestParam(defaultValue = "false") boolean loadFilters,
            @RequestParam(defaultValue = "false") boolean loadDistinct) {
        DltPageResponseDTO pageResponse = metricsQueryService.getDltErrorsPaginated(
                topic, topicMode, microservice, microserviceMode, status, statusMode, errorType, errorTypeMode,
                search, page, size, loadFilters, loadDistinct);
        return ResponseEntity.ok(ApiDtoResponse.success(pageResponse));
    }

    @Operation(summary = "Check if header type exists",
            description = "Checks if the header type exists in the metrics table")
    @GetMapping("/dlt/check-header")
    public ResponseEntity<ApiDtoResponse<Boolean>> checkHeaderExists(
            @RequestParam("headerType") String headerType) {
        boolean exists = metricsQueryService.checkHeaderExists(headerType);
        return ResponseEntity.ok(ApiDtoResponse.success(exists));
    }

    @ExceptionHandler({
        org.apache.catalina.connector.ClientAbortException.class,
        org.springframework.web.context.request.async.AsyncRequestNotUsableException.class
    })
    @ResponseStatus(org.springframework.http.HttpStatus.OK)
    public void handleClientDisconnect(Exception ex) {
        log.info("SSE client disconnected voluntarily or connection was closed: {}", ex.getMessage());
    }

    @Operation(summary = "Get all level runs",
            description = "Returns a list of all level runs history")
    @GetMapping("/level-runs")
    public ResponseEntity<ApiDtoResponse<List<LevelRunEntity>>> getAllLevelRuns() {
        List<LevelRunEntity> list = levelRunsService.getAllLevelRuns();
        return ResponseEntity.ok(ApiDtoResponse.success(list));
    }

    @Operation(summary = "Save or update a level run",
            description = "Creates a new level run or updates an existing one")
    @PostMapping("/level-runs")
    public ResponseEntity<ApiDtoResponse<LevelRunEntity>> saveOrUpdateLevelRun(
            @RequestBody LevelRunEntity levelRun) {
        LevelRunEntity saved = levelRunsService.saveOrUpdateLevelRun(levelRun);
        return ResponseEntity.ok(ApiDtoResponse.success(saved));
    }

    @Operation(summary = "Clear all level runs history",
            description = "Deletes all level runs from the database")
    @DeleteMapping("/level-runs")
    public ResponseEntity<ApiDtoResponse<Void>> clearLevelRunsHistory() {
        levelRunsService.clearHistory();
        return ResponseEntity.ok(ApiDtoResponse.success(null, "Level runs history cleared successfully"));
    }

    @Operation(summary = "Delete a specific level run",
            description = "Deletes a specific level run by its ID")
    @DeleteMapping("/level-runs/{id}")
    public ResponseEntity<ApiDtoResponse<Void>> deleteLevelRun(@PathVariable Long id) {
        levelRunsService.deleteLevelRun(id);
        return ResponseEntity.ok(ApiDtoResponse.success(null, "Level run deleted successfully"));
    }

    @Operation(summary = "Get all levels",
            description = "Returns a list of all available levels")
    @GetMapping("/levels")
    public ResponseEntity<ApiDtoResponse<List<LevelEntity>>> getAllLevels() {
        List<LevelEntity> list = levelService.getAllLevels();
        return ResponseEntity.ok(ApiDtoResponse.success(list));
    }

    @Operation(summary = "Add a new level",
            description = "Creates a new level in the database")
    @PostMapping("/levels")
    public ResponseEntity<ApiDtoResponse<LevelEntity>> addLevel(
            @RequestBody LevelEntity level) {
        try {
            LevelEntity saved = levelService.addLevel(level.getName());
            return ResponseEntity.ok(ApiDtoResponse.success(saved));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiDtoResponse.error(e.getMessage(), "DUPLICATE_LEVEL"));
        }
    }

    @Operation(summary = "Edit a level name",
            description = "Updates an existing level name and its uses in runs history")
    @PutMapping("/levels/{id}")
    public ResponseEntity<ApiDtoResponse<LevelEntity>> editLevel(
            @PathVariable Long id,
            @RequestBody LevelEntity level) {
        try {
            LevelEntity updated = levelService.editLevel(id, level.getName());
            return ResponseEntity.ok(ApiDtoResponse.success(updated));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(ApiDtoResponse.error(e.getMessage(), "INVALID_LEVEL_UPDATE"));
        }
    }

}