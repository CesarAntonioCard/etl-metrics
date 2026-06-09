package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.dto.ApiDtoResponse;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.BatchReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessError;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessRequestType;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessResult;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

@Service
@Slf4j
@RequiredArgsConstructor
public class DltReprocessService {

    @Qualifier("byteArrayKafkaTemplate")
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    private final DltErrorsRepository dltErrorsRepository;
    private final SseService sseService;

    public ApiDtoResponse<ReprocessResult> reprocess(Long errorDLTId) throws JsonProcessingException, ClassNotFoundException {

        try {
            // Get entity error
            DltErrorEntity errorDltEntity = dltErrorsRepository.findById(errorDLTId).orElse(null);

            // Validate if conflicts exists and is not reprocessed
            //validateReprocess(errorDltEntity);

            if (errorDltEntity == null) {
                String errorMsg = String.format("Error DLT not found in Reprocess, with id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiDtoResponse.error(errorMsg, "DLT_NOT_FOUND");
            }

            if ("SUCCESS".equals(errorDltEntity.getLastReprocessResult())) {
                String errorMsg = String.format("Error DLT already successfully reprocessed with id: %s", errorDLTId);
                log.warn(errorMsg);
                return ApiDtoResponse.error(errorMsg, "ALREADY_REPROCESSED");
            }

            if (errorDltEntity.getOriginalValue() == null || errorDltEntity.getOriginalValue().isEmpty()) {
                String errorMsg = String.format("Error DLT has no original value to reprocess. id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiDtoResponse.error(errorMsg, "INVALID_DATA");
            }

            if (errorDltEntity.getOriginalTypeHeaderId() == null) {
                String errorMsg = String.format("Error DLT has no type header to reprocess. id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiDtoResponse.error(errorMsg, "INVALID_DATA");
            }

            // Build record
            ProducerRecord<String, byte[]> record = getStringProducerRecord(errorDltEntity);

            // Increment reprocess count
            dltErrorsRepository.incrementReprocessCount(errorDltEntity.getId());

            // Update reprocess status
            dltErrorsRepository.updateReprocessStatus(errorDltEntity.getId(), "IN_PROGRESS", false);

            // Send reprocessed message
            kafkaTemplate.send(record);

            // Broadcast reprocess event
            sseService.broadcast("reprocess", errorDLTId);

            // Build response
            ReprocessResult result = ReprocessResult.builder()
                    .dltId(errorDltEntity.getId())
                    .topic(errorDltEntity.getTopicName())
                    .controlSenseId(errorDltEntity.getControlSenseId())
                    .originalTypeHeaderId(errorDltEntity.getOriginalTypeHeaderId())
                    .build();

            return ApiDtoResponse.success(result, "DLT error reprocessed successfully");

        } catch (Exception e) {
            String errorMsg = String.format("Error reprocessing DLT with id: %s", errorDLTId);
            log.error(errorMsg, e);
            return ApiDtoResponse.error(errorMsg, "UNKNOWN_ERROR");
        }
    }

    private static ProducerRecord<String, byte[]> getStringProducerRecord(DltErrorEntity errorDltEntity) {
        byte[] valueBytes = errorDltEntity.getOriginalValue().getBytes(StandardCharsets.UTF_8);

        // Send reprocessed message
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                errorDltEntity.getTopicName(),  // tópic original
                errorDltEntity.getControlSenseId(),  // id original
                valueBytes  // original value
        );

        log.info("Reprocessing DLT header type: {}", errorDltEntity.getOriginalTypeHeaderId());

        // Add headers
        record.headers().add("__TypeId__", errorDltEntity.getOriginalTypeHeaderId().getBytes());
        record.headers().add("is-reprocess", "true".getBytes());
        record.headers().add("dlt-id", errorDltEntity.getId().toString().getBytes());
        return record;
    }

    private ApiDtoResponse validateReprocess(DltErrorEntity errorDltEntity) {

        Long errorDLTId = errorDltEntity.getId();

        if (errorDltEntity == null) {
            String errorMsg = String.format("Error DLT not found in Reprocess, with id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiDtoResponse.error(errorMsg, "DLT_NOT_FOUND");
        }

        if ("SUCCESS".equals(errorDltEntity.getLastReprocessResult())) {
            String errorMsg = String.format("Error DLT already successfully reprocessed with id: %s", errorDLTId);
            log.warn(errorMsg);
            return ApiDtoResponse.error(errorMsg, "ALREADY_REPROCESSED");
        }

        if (errorDltEntity.getOriginalValue() == null || errorDltEntity.getOriginalValue().isEmpty()) {
            String errorMsg = String.format("Error DLT has no original value to reprocess. id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiDtoResponse.error(errorMsg, "INVALID_DATA");
        }

        if (errorDltEntity.getOriginalTypeHeaderId() == null) {
            String errorMsg = String.format("Error DLT has no type header to reprocess. id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiDtoResponse.error(errorMsg, "INVALID_DATA");
        }
        return null;
    }


    public ApiDtoResponse<BatchReprocessResult> reprocessDynamic(ReprocessRequestType request) throws JsonProcessingException, ClassNotFoundException {

        List<Long> ids = new ArrayList<>();

        switch (request.getType().toUpperCase()) {
            case "IDS":
                if (request.getIds() == null || request.getIds().isEmpty()) {
                    return ApiDtoResponse.error("IDS list cannot be empty", "INVALID_REQUEST");
                }
                ids = request.getIds();
                break;

            case "TOPIC":
                if (request.getName() == null || request.getName().isEmpty()) {
                    return ApiDtoResponse.error("Topic name cannot be empty", "INVALID_REQUEST");
                }
                List<DltErrorEntity> topicErrors = dltErrorsRepository
                        .findByTopicNameAndReprocessedSuccessfullyFalse(request.getName());
                ids = topicErrors.stream().map(DltErrorEntity::getId).collect(Collectors.toList());
                break;

            case "MICROSERVICE":
                if (request.getName() == null || request.getName().isEmpty()) {
                    return ApiDtoResponse.error("Microservice name cannot be empty", "INVALID_REQUEST");
                }
                List<DltErrorEntity> msErrors = dltErrorsRepository
                        .findByMicroserviceNameAndReprocessedSuccessfullyFalse(request.getName());
                ids = msErrors.stream().map(DltErrorEntity::getId).collect(Collectors.toList());
                break;

            case "ALL":
                List<DltErrorEntity> allPending = dltErrorsRepository.findByReprocessedSuccessfullyFalse();
                ids = allPending.stream().map(DltErrorEntity::getId).collect(Collectors.toList());
                break;

            default:
                return ApiDtoResponse.error("Invalid reprocess type: " + request.getType(),
                        "INVALID_REQUEST");
        }

        if (ids.isEmpty()) {
            return ApiDtoResponse.success(BatchReprocessResult.builder()
                    .total(0)
                    .successCount(0)
                    .failedCount(0)
                    .successes(new ArrayList<>())
                    .errors(new ArrayList<>())
                    .build(), "No pending messages found for the specified criteria");
        }

        return reprocessBatch(ids);
    }

    public ApiDtoResponse<BatchReprocessResult> reprocessBatch(List<Long> ids) throws JsonProcessingException, ClassNotFoundException {

        List<ReprocessResult> successes = new ArrayList<>();
        List<ReprocessError> errors = new ArrayList<>();

        for (Long id : ids) {
            ApiDtoResponse<ReprocessResult> response = reprocess(id);

            if (response.isSuccess()) {
                successes.add(response.getData());
            } else {
                errors.add(ReprocessError.builder()
                        .dltId(id)
                        .errorMessage(response.getMessage())
                        .errorCode(response.getErrorCode())
                        .build());
            }
        }

        BatchReprocessResult result = BatchReprocessResult.builder()
                .total(ids.size())
                .successCount(successes.size())
                .failedCount(errors.size())
                .successes(successes)
                .errors(errors)
                .build();

        if (errors.isEmpty()) {
            return ApiDtoResponse.success(result, "All messages reprocessed successfully");
        } else if (successes.isEmpty()) {

            return ApiDtoResponse.<BatchReprocessResult>builder()
                    .success(false)
                    .message("All messages failed to reprocess")
                    .errorCode("BATCH_ALL_FAILED")
                    .data(result)
                    .timestamp(System.currentTimeMillis())
                    .build();
        } else {
            return ApiDtoResponse.success(result, String.format("Partial success: %d success, %d failed",
                    successes.size(), errors.size()));
        }
    }

}
