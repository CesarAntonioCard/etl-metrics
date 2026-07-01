package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.data.jpa.domain.Specification;
import jakarta.persistence.criteria.Predicate;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.dto.ApiDtoResponse;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.BatchReprocessResult;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessError;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessRequestType;
import pe.ms4m.kafka.etl.metrics.dto.reprocess.ReprocessResult;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;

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
    private final MicroserviceTopicMetricsRepository metricsRepository;

    public static String resolveTopicName(String originalTopic, String targetTopicType) {
        if (originalTopic == null) {
            return null;
        }
        if (targetTopicType == null || targetTopicType.trim().isEmpty()) {
            return originalTopic;
        }
        String target = targetTopicType.trim().toLowerCase();
        return originalTopic.replaceAll("(?i)\\b(read|create|update|delete)\\b", target);
    }

    public ApiDtoResponse<ReprocessResult> reprocess(Long errorDLTId) throws JsonProcessingException, ClassNotFoundException {
        return reprocess(errorDLTId, null, null);
    }

    public ApiDtoResponse<ReprocessResult> reprocess(Long errorDLTId, String targetTopicType) throws JsonProcessingException, ClassNotFoundException {
        return reprocess(errorDLTId, targetTopicType, null);
    }

    public ApiDtoResponse<ReprocessResult> reprocess(Long errorDLTId, String targetTopicType, String customHeaderType) throws JsonProcessingException, ClassNotFoundException {
        return reprocess(errorDLTId, targetTopicType, customHeaderType, null);
    }

    public ApiDtoResponse<ReprocessResult> reprocess(Long errorDLTId, String targetTopicType, String customHeaderType, String customPayload) throws JsonProcessingException, ClassNotFoundException {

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

            if (customPayload != null && !customPayload.trim().isEmpty()) {
                errorDltEntity.setOriginalValue(customPayload);
                errorDltEntity = dltErrorsRepository.save(errorDltEntity);
                log.info("Overrode originalValue with customPayload for DLT ID: {}", errorDLTId);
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

            if (customHeaderType != null && !customHeaderType.trim().isEmpty()) {
                errorDltEntity.setOriginalTypeHeaderId(customHeaderType.trim());
                dltErrorsRepository.save(errorDltEntity);
                log.info("Overrode originalTypeHeaderId with customHeaderType: {} for DLT ID: {}", customHeaderType, errorDLTId);
            } else if (errorDltEntity.getOriginalTypeHeaderId() == null || errorDltEntity.getOriginalTypeHeaderId().trim().isEmpty()) {
                String fallbackHeader = metricsRepository.findOriginalHeaderTypeByTopicName(errorDltEntity.getTopicName());
                if (fallbackHeader != null && !fallbackHeader.trim().isEmpty()) {
                    errorDltEntity.setOriginalTypeHeaderId(fallbackHeader);
                    dltErrorsRepository.save(errorDltEntity);
                    log.info("Successfully recovered originalTypeHeaderId: {} for DLT ID: {} from fallback topic lookup", fallbackHeader, errorDLTId);
                }
            }

            if (errorDltEntity.getOriginalTypeHeaderId() == null || errorDltEntity.getOriginalTypeHeaderId().trim().isEmpty()) {
                String errorMsg = String.format("Error DLT has no type header to reprocess. id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiDtoResponse.error(errorMsg, "INVALID_DATA");
            }

            String targetTopicName = resolveTopicName(errorDltEntity.getTopicName(), targetTopicType);

            // Build record
            ProducerRecord<String, byte[]> record = getStringProducerRecord(errorDltEntity, targetTopicName);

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
                    .topic(targetTopicName)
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

    private static ProducerRecord<String, byte[]> getStringProducerRecord(DltErrorEntity errorDltEntity, String resolvedTopicName) {
        byte[] valueBytes = errorDltEntity.getOriginalValue().getBytes(StandardCharsets.UTF_8);

        // Send reprocessed message
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                resolvedTopicName,  // tópic resuelto
                errorDltEntity.getControlSenseId(),  // id original
                valueBytes  // original value
        );

        log.info("Reprocessing DLT header type: {} to topic: {}", errorDltEntity.getOriginalTypeHeaderId(), resolvedTopicName);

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

        if (errorDltEntity.getOriginalTypeHeaderId() == null || errorDltEntity.getOriginalTypeHeaderId().trim().isEmpty()) {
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
                if (hasFilters(request)) {
                    Specification<DltErrorEntity> spec = buildPendingFilteredSpecification(request);
                    List<DltErrorEntity> filteredPending = dltErrorsRepository.findAll(spec);
                    ids = filteredPending.stream().map(DltErrorEntity::getId).collect(Collectors.toList());
                } else {
                    List<DltErrorEntity> allPending = dltErrorsRepository.findByReprocessedSuccessfullyFalse();
                    ids = allPending.stream().map(DltErrorEntity::getId).collect(Collectors.toList());
                }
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

        return reprocessBatch(ids, request.getTargetTopicType(), request.getCustomHeaderType(), request.getCustomPayloads());
    }

    public ApiDtoResponse<BatchReprocessResult> reprocessBatch(List<Long> ids) throws JsonProcessingException, ClassNotFoundException {
        return reprocessBatch(ids, null, null, null);
    }

    public ApiDtoResponse<BatchReprocessResult> reprocessBatch(List<Long> ids, String targetTopicType) throws JsonProcessingException, ClassNotFoundException {
        return reprocessBatch(ids, targetTopicType, null, null);
    }

    public ApiDtoResponse<BatchReprocessResult> reprocessBatch(List<Long> ids, String targetTopicType, String customHeaderType) throws JsonProcessingException, ClassNotFoundException {
        return reprocessBatch(ids, targetTopicType, customHeaderType, null);
    }

    public ApiDtoResponse<BatchReprocessResult> reprocessBatch(List<Long> ids, String targetTopicType, String customHeaderType, java.util.Map<Long, String> customPayloads) throws JsonProcessingException, ClassNotFoundException {

        List<ReprocessResult> successes = new ArrayList<>();
        List<ReprocessError> errors = new ArrayList<>();

        for (Long id : ids) {
            String customPayload = (customPayloads != null) ? customPayloads.get(id) : null;
            ApiDtoResponse<ReprocessResult> response = reprocess(id, targetTopicType, customHeaderType, customPayload);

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

    private boolean hasFilters(ReprocessRequestType request) {
        return (request.getTopic() != null && !request.getTopic().isEmpty()) ||
               (request.getMicroservice() != null && !request.getMicroservice().isEmpty()) ||
               (request.getStatus() != null && !request.getStatus().isEmpty()) ||
               (request.getErrorType() != null && !request.getErrorType().isEmpty()) ||
               (request.getSearch() != null && !request.getSearch().trim().isEmpty());
    }

    private Specification<DltErrorEntity> buildPendingFilteredSpecification(ReprocessRequestType request) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();

            // Force pending (not successfully reprocessed)
            predicates.add(cb.equal(root.get("reprocessedSuccessfully"), false));

            if (request.getTopic() != null && !request.getTopic().isEmpty()) {
                predicates.add(cb.equal(root.get("topicName"), request.getTopic()));
            }
            if (request.getMicroservice() != null && !request.getMicroservice().isEmpty()) {
                predicates.add(cb.equal(root.get("microserviceName"), request.getMicroservice()));
            }
            if (request.getErrorType() != null && !request.getErrorType().isEmpty()) {
                String errorType = request.getErrorType();
                if (errorType.contains(".")) {
                    predicates.add(cb.equal(root.get("errorType"), errorType));
                } else {
                    predicates.add(cb.or(
                            cb.equal(root.get("errorType"), errorType),
                            cb.like(root.get("errorType"), "%." + errorType)
                    ));
                }
            }

            if (request.getStatus() != null && !request.getStatus().isEmpty()) {
                switch (request.getStatus().toUpperCase()) {
                    case "IN_PROGRESS":
                        predicates.add(cb.equal(root.get("lastReprocessResult"), "IN_PROGRESS"));
                        break;
                    case "FAILED":
                        predicates.add(cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"));
                        predicates.add(cb.greaterThan(root.get("reprocessCount"), 0));
                        break;
                    case "PENDING":
                        predicates.add(cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"));
                        predicates.add(cb.equal(root.get("reprocessCount"), 0));
                        break;
                }
            }

            if (request.getSearch() != null && !request.getSearch().trim().isEmpty()) {
                String searchPattern = "%" + request.getSearch().trim().toLowerCase() + "%";
                List<Predicate> searchPredicates = new ArrayList<>();
                searchPredicates.add(cb.like(cb.lower(root.get("microserviceName")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("topicName")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("errorType")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("errorMessage")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(cb.coalesce(root.get("controlSenseId"), "")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(cb.coalesce(root.get("originalValue"), "")), searchPattern));
                
                try {
                    Long idSearch = Long.parseLong(request.getSearch().trim());
                    searchPredicates.add(cb.equal(root.get("id"), idSearch));
                } catch (NumberFormatException e) {
                    // Ignore
                }

                predicates.add(cb.or(searchPredicates.toArray(new Predicate[0])));
            }

            return cb.and(predicates.toArray(new Predicate[0]));
        };
    }

}
