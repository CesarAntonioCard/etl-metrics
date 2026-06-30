package pe.ms4m.kafka.etl.metrics.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.data.jpa.domain.Specification;
import org.springframework.stereotype.Service;
import jakarta.persistence.EntityManager;
import jakarta.persistence.criteria.CriteriaBuilder;
import jakarta.persistence.criteria.CriteriaQuery;
import jakarta.persistence.criteria.Predicate;
import jakarta.persistence.criteria.Root;
import pe.ms4m.kafka.etl.metrics.dto.*;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltPageResponseDTO;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusBatchResponse;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusDTO;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.entity.MicroserviceTopicMetricsEntity;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;
import pe.ms4m.kafka.etl.metrics.repository.LevelRunsRepository;

import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class MetricsQueryService {

    private static final int LIMIT_ERROR_MESSAGES_SHOW = 3;
    private final MicroserviceTopicMetricsRepository metricsRepository;
    private final DltErrorsRepository dltErrorsRepository;
    private final LevelRunsRepository levelRunsRepository;
    private final EntityManager entityManager;

    /**
     * Global metrics view: summary of all microservices
     */
    public GlobalMetricsDTO getGlobalMetrics() {
        // Get active run topic filter
        List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
        String topicFilter = "TODOS";
        if (!activeRuns.isEmpty()) {
            topicFilter = activeRuns.get(0).getTopicFilter();
            if (topicFilter == null) {
                topicFilter = "TODOS";
            }
        }
        final String finalTopicFilter = topicFilter;

        List<MicroserviceTopicMetricsEntity> allMetrics = metricsRepository.findAll();
        if ("READ".equalsIgnoreCase(finalTopicFilter)) {
            allMetrics = allMetrics.stream()
                    .filter(m -> m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read"))
                    .collect(Collectors.toList());
        }

        // Group by microservice
        Map<String, List<MicroserviceTopicMetricsEntity>> byMicroservice = allMetrics.stream()
                .collect(Collectors.groupingBy(MicroserviceTopicMetricsEntity::getMicroserviceName));

        // Totals globally
        long totalReceived = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = Math.max(0L, totalReceived - (totalSuccess + totalDLTRemaining));
        double overallSuccessRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

        long totalTopicsReceived = allMetrics.stream()
                .filter(m -> m.getReceivedCount() > 0)
                .count();
        long totalTopicsDLQ = allMetrics.stream()
                .filter(m -> m.getDltCount() > 0)
                .count();

        // Microservice summary
        List<MicroserviceSummaryDTO> microservices = new ArrayList<>();
        for (Map.Entry<String, List<MicroserviceTopicMetricsEntity>> entry : byMicroservice.entrySet()) {
            String msName = entry.getKey();
            long msReceived = entry.getValue().stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
            long msSuccess = entry.getValue().stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
            long msDlt = entry.getValue().stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
            long msReprocessedSuccessfully = entry.getValue().stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
            long msDLTRemaining = msDlt - msReprocessedSuccessfully;
            long msPending = Math.max(0L, msReceived - (msSuccess + msDLTRemaining));
            double msSuccessRate = msReceived > 0 ? (msSuccess * 100.0 / msReceived) : 100.0;
            long msTopics = entry.getValue().size();
            long msTopicsDlt = entry.getValue().stream().filter(e -> e.getDltCount() > 0).count();

            java.time.LocalDateTime threshold = java.time.LocalDateTime.now().minusMinutes(2);
            boolean msReprocessing = dltErrorsRepository.existsByMicroserviceNameAndLastReprocessResultAndReprocessedSuccessfullyFalseAndLastReprocessedAtAfter(
                    msName, "IN_PROGRESS", threshold);

            // Calculate last message timestamp for microservice based on filter
            Long msLastMessageTimestamp = entry.getValue().stream()
                    .filter(m -> {
                        if ("READ".equals(finalTopicFilter)) {
                            return m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read");
                        }
                        return true;
                    })
                    .map(MicroserviceTopicMetricsEntity::getLastMessageTimestamp)
                    .filter(Objects::nonNull)
                    .max(Long::compare)
                    .orElse(null);

            microservices.add(MicroserviceSummaryDTO.builder()
                    .ms(msName)
                    .topics(msTopics)
                    .topicsDlt(msTopicsDlt)
                    .msgReceived(msReceived)
                    .msgSuccess(msSuccess)
                    .msgDLQRemaining(msDLTRemaining)
                    .msgDLT(msDlt)
                    .msgReprocessedSuccessfully(msReprocessedSuccessfully)
                    .msgPending(msPending)
                    .successRate(msSuccessRate)
                    .reprocessing(msReprocessing)
                    .lastMessageTimestamp(msLastMessageTimestamp)
                    .build());
        }

        // Calculate global last message timestamp based on filter
        Long globalLastMessageTimestamp = allMetrics.stream()
                .filter(m -> {
                    if ("READ".equals(finalTopicFilter)) {
                        return m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read");
                    }
                    return true;
                })
                .map(MicroserviceTopicMetricsEntity::getLastMessageTimestamp)
                .filter(Objects::nonNull)
                .max(Long::compare)
                .orElse(null);

        return GlobalMetricsDTO.builder()
                .timestamp(System.currentTimeMillis())
                .totalMicroservices(byMicroservice.entrySet().size())
                .totalMsgReceived(totalReceived)
                .totalMsgSuccessfully(totalSuccess)
                .totalMsgPendingProcessing(totalPending)
                .totalMsgDLQRemaining(totalDLTRemaining)
                .totalMsgReprocessedSuccessfully(totalReprocessedSuccessfully)
                .totalMsgDLQ(totalDlt)
                .totalTopicsReceived((int) totalTopicsReceived)
                .totalTopicsDLQ((int) totalTopicsDLQ)
                .overallSuccessRate(overallSuccessRate)
                .microservices(microservices)
                .lastMessageTimestamp(globalLastMessageTimestamp)
                .build();
    }

    /**
     * Specific microservice detail
     */
    public MicroserviceDetailDTO getMicroserviceDetail(String microserviceName) {
        List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
        String topicFilter = "TODOS";
        if (!activeRuns.isEmpty()) {
            topicFilter = activeRuns.get(0).getTopicFilter();
            if (topicFilter == null) {
                topicFilter = "TODOS";
            }
        }

        List<MicroserviceTopicMetricsEntity> metrics = metricsRepository.findByMicroserviceName(microserviceName);
        if ("READ".equalsIgnoreCase(topicFilter)) {
            metrics = metrics.stream()
                    .filter(m -> m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read"))
                    .collect(Collectors.toList());
        }

        if (metrics.isEmpty()) {
            return null;
        }

        long totalReceived = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = Math.max(0L, totalReceived - (totalSuccess + totalDLTRemaining));
        double successRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

        long totalTopicsReceived = metrics.stream()
                .filter(m -> m.getReceivedCount() > 0)
                .count();
        long totalTopicsDLQ = metrics.stream()
                .filter(m -> m.getDltCount() > 0)
                .count();

        // Topic detail (only topics with DLT)
        List<TopicDetailDTO> topicsDLQ = new ArrayList<>();

        for (MicroserviceTopicMetricsEntity metric : metrics) {
            if (metric.getDltCount() == 0) {
                continue;
            }

            // Get errors for this topic (with limit of 3 msgs per type)
            List<DltErrorEntity> errors = dltErrorsRepository
                    .findByMicroserviceNameAndTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(
                            microserviceName, metric.getTopicName());

            Map<String, ErrorTypeDetailDTO> errorTypes = getStringErrorTypeDetailDTOMap(errors, true);

            long success = metric.getSuccessCount();
            long received = metric.getReceivedCount();
            long dlt = metric.getDltCount();
            long reprocessedSuccessfully = metric.getSuccessReprocessCount();
            long dLTRemaining = dlt - reprocessedSuccessfully;
            long pending = Math.max(0L, received - (success + dLTRemaining));
            double topicSuccessRate = received > 0 ? (success * 100.0 / received) : 100.0;

            topicsDLQ.add(TopicDetailDTO.builder()
                    .topic(metric.getTopicName())
                    .msgReceived(received)
                    .msgSuccess(success)
                    .msgDLQRemaining(dLTRemaining)
                    .msgReprocessedSuccessfully(reprocessedSuccessfully)
                    .msgDLT(dlt)
                    .msgPending(pending)
                    .successRate(topicSuccessRate)
                    .errorTypes(errorTypes)
                    .build());
        }

        return MicroserviceDetailDTO.builder()
                .ms(microserviceName)
                .timestamp(System.currentTimeMillis())
                .totalMsgReceived(totalReceived)
                .totalMsgSuccessfullyProcessed(totalSuccess)
                .totalMsgPendingProcessing(totalPending)
                .totalMsgDLQRemaining(totalDLTRemaining)
                .totalMsgReprocessedSuccessfully(totalReprocessedSuccessfully)
                .totalMsgDLQ(totalDlt)
                .totalTopicsReceived((int) totalTopicsReceived)
                .totalTopicsDLQ((int) totalTopicsDLQ)
                .overallSuccessRate(successRate)
                .topicsDLQ(topicsDLQ)
                .build();
    }

    /**
     * Specific topic metrics (all msgs, no limit)
     */
    public TopicMetricsDTO getTopicMetrics(String topicName) {
        List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
        String topicFilter = "TODOS";
        if (!activeRuns.isEmpty()) {
            topicFilter = activeRuns.get(0).getTopicFilter();
            if (topicFilter == null) {
                topicFilter = "TODOS";
            }
        }
        if ("READ".equalsIgnoreCase(topicFilter)) {
            if (topicName == null || !topicName.toLowerCase().contains("read")) {
                return null;
            }
        }

        List<MicroserviceTopicMetricsEntity> metrics = metricsRepository.findByTopicName(topicName);

        if (metrics.isEmpty()) {
            return null;
        }

        long totalReceived = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = Math.max(0L, totalReceived - (totalSuccess + totalDLTRemaining));
        double successRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

        // Consumer list of microservices that consume this topic
        List<String> microservices = metrics.stream()
                .map(MicroserviceTopicMetricsEntity::getMicroserviceName)
                .distinct()
                .sorted()
                .collect(Collectors.toList());

        // Get ALL errors for this topic (no limit)
        List<DltErrorEntity> errors = dltErrorsRepository.findByTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(topicName);
        Map<String, ErrorTypeDetailDTO> errorTypes = getStringErrorTypeDetailDTOMap(errors, false);

        return TopicMetricsDTO.builder()
                .topic(topicName)
                .msgReceived(totalReceived)
                .msgSuccess(totalSuccess)
                .msgDLQRemaining(totalDLTRemaining)
                .msgReprocessedSuccessfully(totalReprocessedSuccessfully)
                .msgDLT(totalDlt)
                .msgPending(totalPending)
                .successRate(successRate)
                .microservices(microservices)
                .errorTypes(errorTypes)
                .build();
    }

    /**
     * Get all topics
     */
    public ResponseTopicsDTO getAllTopics() {
        ResponseTopicsDTO response = new ResponseTopicsDTO();
        List<TopicMetricsDTO> listTopicsDetail = new ArrayList<>();
        List<MicroserviceTopicMetricsEntity> allMetrics = metricsRepository.findAll();

        List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
        String topicFilter = "TODOS";
        if (!activeRuns.isEmpty()) {
            topicFilter = activeRuns.get(0).getTopicFilter();
            if (topicFilter == null) {
                topicFilter = "TODOS";
            }
        }
        if ("READ".equalsIgnoreCase(topicFilter)) {
            allMetrics = allMetrics.stream()
                    .filter(m -> m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read"))
                    .collect(Collectors.toList());
        }

        processGetTopics(allMetrics, listTopicsDetail, response);
        return response;
    }

    /**
     * Get all topics by filter DLT
     */
    public ResponseTopicsDTO getAllTopicsByContainDLT(boolean onlyDLTContain) {
        ResponseTopicsDTO response = new ResponseTopicsDTO();
        List<TopicMetricsDTO> listTopicsDetail = new ArrayList<>();
        List<MicroserviceTopicMetricsEntity> allMetrics = metricsRepository.finByDLTIsCero(onlyDLTContain);

        List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
        String topicFilter = "TODOS";
        if (!activeRuns.isEmpty()) {
            topicFilter = activeRuns.get(0).getTopicFilter();
            if (topicFilter == null) {
                topicFilter = "TODOS";
            }
        }
        if ("READ".equalsIgnoreCase(topicFilter)) {
            allMetrics = allMetrics.stream()
                    .filter(m -> m.getTopicName() != null && m.getTopicName().toLowerCase().contains("read"))
                    .collect(Collectors.toList());
        }

        processGetTopics(allMetrics, listTopicsDetail, response);
        return response;
    }

    /**
     * Reset all counters
     */
    public void resetAllMetrics() {
        metricsRepository.deleteAll();
        dltErrorsRepository.deleteAll();
    }

    /**
     * Get all topics
     */
    private void processGetTopics(List<MicroserviceTopicMetricsEntity> allMetrics, List<TopicMetricsDTO> listTopicsDetail, ResponseTopicsDTO response) {
        // Group topics by topic
        Map<String, List<MicroserviceTopicMetricsEntity>> byTopic = allMetrics.stream()
                .collect(Collectors.groupingBy(MicroserviceTopicMetricsEntity::getTopicName));

        for (Map.Entry<String, List<MicroserviceTopicMetricsEntity>> entry : byTopic.entrySet()) {
            String topicName = entry.getKey();
            List<MicroserviceTopicMetricsEntity> topicMetrics = entry.getValue();

            long totalReceived = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
            long totalSuccess = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
            long totalDlt = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
            long totalReprocessedSuccessfully = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
            long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
            long totalPending = Math.max(0L, totalReceived - (totalSuccess + totalDLTRemaining));
            double successRate = totalReceived > 0 ? (topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum() * 100.0 / totalReceived) : 100.0;

            List<String> microservices = topicMetrics.stream()
                    .map(MicroserviceTopicMetricsEntity::getMicroserviceName)
                    .distinct()
                    .sorted()
                    .collect(Collectors.toList());

            // Optimize listing: do not query large DLT table for topic lists (errorTypes details are not used in UI tables)
            Map<String, ErrorTypeDetailDTO> errorTypes = Collections.emptyMap();

            listTopicsDetail.add(TopicMetricsDTO.builder()
                    .topic(topicName)
                    .msgReceived(totalReceived)
                    .msgSuccess(totalSuccess)
                    .msgDLT(totalDlt)
                    .msgDLQRemaining(totalDLTRemaining)
                    .msgReprocessedSuccessfully(totalReprocessedSuccessfully)
                    .msgPending(totalPending)
                    .successRate(successRate)
                    .microservices(microservices)
                    .errorTypes(errorTypes)
                    .build());
        }

        response.setTotal(listTopicsDetail.size());
        response.setTopics(listTopicsDetail);
    }

    /**
     * Get error types for a topic
     */
    private Map<String, ErrorTypeDetailDTO> getStringErrorTypeDetailDTOMap(List<DltErrorEntity> errors, boolean hasLimit) {

        Map<String, ErrorTypeDetailDTO> errorTypes = new LinkedHashMap<>();

        for (DltErrorEntity error : errors) {
            String errorType = error.getErrorType();
            if (!errorTypes.containsKey(errorType)) {
                errorTypes.put(errorType, ErrorTypeDetailDTO.builder()
                        .count(0L)
                        .messages(new ArrayList<>())
                        .build());
            }
            ErrorTypeDetailDTO detail = errorTypes.get(errorType);

            detail.setCount(detail.getCount() + 1);
            if (hasLimit && detail.getMessages().size() < LIMIT_ERROR_MESSAGES_SHOW) {
                detail.getMessages().add(error.getErrorMessage());
            } else if (!hasLimit) {
                detail.getMessages().add(error.getErrorMessage());
            }

        }
        return errorTypes;
    }

    /**
     * Get DLT reprocess status for multiple IDs with summary and filter
     */
    public DltStatusBatchResponse getDltStatusBatch(List<Long> ids, Boolean onlySuccess) {
        List<DltErrorEntity> errors = dltErrorsRepository.findAllById(ids);

        List<DltStatusDTO> allResults = errors.stream()
                .map(error -> DltStatusDTO.builder()
                        .dltId(error.getId())
                        .topic(error.getTopicName())
                        .microservice(error.getMicroserviceName())
                        .controlSenseId(error.getControlSenseId())
                        .reprocessed(error.getReprocessCount() > 0)
                        .reprocessedSuccessfully(error.getReprocessedSuccessfully())
                        .reprocessCount(error.getReprocessCount())
                        .lastReprocessResult(error.getLastReprocessResult())
                        .lastReprocessedAt(error.getLastReprocessedAt())
                        .originalValue(error.getOriginalValue())
                        .errorType(error.getErrorType())
                        .errorMessage(error.getErrorMessage())
                        .originalTypeHeaderId(error.getOriginalTypeHeaderId())
                        .build())
                .collect(Collectors.toList());

        // Filter by onlySuccess if present
        List<DltStatusDTO> filteredResults = allResults;
        if (onlySuccess != null) {
            filteredResults = allResults.stream()
                    .filter(r -> r.isReprocessedSuccessfully() == onlySuccess)
                    .collect(Collectors.toList());
        }

        // Calculate summary
        long successCount = allResults.stream().filter(DltStatusDTO::isReprocessedSuccessfully).count();
        long pendingCount = allResults.size() - successCount;

        return DltStatusBatchResponse.builder()
                .total(allResults.size())
                .successCount((int) successCount)
                .pendingCount((int) pendingCount)
                .items(filteredResults)
                .build();
    }

    /**
     * Get all DLT errors, optionally filtered by topic or microservice
     */
    public List<DltStatusDTO> getDltErrors(String topic, String microservice) {
        List<DltErrorEntity> errors;
        if (topic != null && !topic.isEmpty() && microservice != null && !microservice.isEmpty()) {
            errors = dltErrorsRepository.findByMicroserviceNameAndTopicNameOrderByOccurredAtDesc(microservice, topic);
        } else if (topic != null && !topic.isEmpty()) {
            errors = dltErrorsRepository.findByTopicNameOrderByOccurredAtDesc(topic);
        } else if (microservice != null && !microservice.isEmpty()) {
            errors = dltErrorsRepository.findByMicroserviceNameOrderByOccurredAtDesc(microservice);
        } else {
            errors = dltErrorsRepository.findAllByOrderByOccurredAtDesc();
        }

        return errors.stream()
                .map(error -> DltStatusDTO.builder()
                        .dltId(error.getId())
                        .topic(error.getTopicName())
                        .microservice(error.getMicroserviceName())
                        .controlSenseId(error.getControlSenseId())
                        .reprocessed(error.getReprocessCount() > 0)
                        .reprocessedSuccessfully(error.getReprocessedSuccessfully())
                        .reprocessCount(error.getReprocessCount())
                        .lastReprocessResult(error.getLastReprocessResult())
                        .lastReprocessedAt(error.getLastReprocessedAt())
                        .originalValue(error.getOriginalValue())
                        .errorType(error.getErrorType())
                        .errorMessage(error.getErrorMessage())
                        .originalTypeHeaderId(error.getOriginalTypeHeaderId())
                        .build())
                .collect(Collectors.toList());
    }

    public DltPageResponseDTO getDltErrorsPaginated(
            String topic, String topicMode,
            String microservice, String microserviceMode,
            String status, String statusMode,
            String errorType, String errorTypeMode,
            String search, int page, int size,
            boolean loadFilters, boolean loadDistinct) {
        Specification<DltErrorEntity> spec = buildDltSpecification(
                topic, topicMode, microservice, microserviceMode, status, statusMode, errorType, errorTypeMode, search);
        
        List<DltStatusDTO> items = new ArrayList<>();
        long totalItems = 0;
        int totalPages = 0;

        if (size > 0) {
            Pageable pageable = PageRequest.of(page, size, Sort.by(Sort.Direction.DESC, "occurredAt"));
            Page<DltErrorEntity> errorPage = dltErrorsRepository.findAll(spec, pageable);
            
            items = errorPage.getContent().stream()
                    .map(error -> DltStatusDTO.builder()
                            .dltId(error.getId())
                            .topic(error.getTopicName())
                            .microservice(error.getMicroserviceName())
                            .controlSenseId(error.getControlSenseId())
                            .reprocessed(error.getReprocessCount() > 0)
                            .reprocessedSuccessfully(error.getReprocessedSuccessfully())
                            .reprocessCount(error.getReprocessCount())
                            .lastReprocessResult(error.getLastReprocessResult())
                            .lastReprocessedAt(error.getLastReprocessedAt())
                            .originalValue(error.getOriginalValue())
                            .errorType(error.getErrorType())
                            .errorMessage(error.getErrorMessage())
                            .originalTypeHeaderId(error.getOriginalTypeHeaderId())
                            .build())
                    .collect(Collectors.toList());
            totalItems = errorPage.getTotalElements();
            totalPages = errorPage.getTotalPages();
        } else {
            totalItems = dltErrorsRepository.count(spec);
            totalPages = 0;
        }

        long pendingCount = -1;
        long successCount = -1;
        long failedCount = -1;
        long inProgressCount = -1;
        List<String> distinctMicroservices = null;
        List<String> distinctTopics = null;
        List<String> distinctErrorTypes = null;

        if (loadFilters) {
            Specification<DltErrorEntity> statsSpec = buildDltSpecification(
                    topic, topicMode, microservice, microserviceMode, null, null, errorType, errorTypeMode, search);

            // Optimize count queries into a single conditional aggregation query
            jakarta.persistence.criteria.CriteriaBuilder cb = entityManager.getCriteriaBuilder();
            jakarta.persistence.criteria.CriteriaQuery<Object[]> cq = cb.createQuery(Object[].class);
            jakarta.persistence.criteria.Root<DltErrorEntity> root = cq.from(DltErrorEntity.class);

            jakarta.persistence.criteria.Predicate filterPredicate = statsSpec.toPredicate(root, cq, cb);
            if (filterPredicate != null) {
                cq.where(filterPredicate);
            }

            jakarta.persistence.criteria.Expression<Long> pendingExpr = cb.sum(
                    cb.<Long>selectCase()
                            .when(cb.and(
                                    cb.equal(root.get("reprocessedSuccessfully"), false),
                                    cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"),
                                    cb.equal(root.get("reprocessCount").as(Integer.class), 0)
                            ), 1L)
                            .otherwise(0L)
            );

            jakarta.persistence.criteria.Expression<Long> successExpr = cb.sum(
                    cb.<Long>selectCase()
                            .when(cb.equal(root.get("reprocessedSuccessfully"), true), 1L)
                            .otherwise(0L)
            );

            jakarta.persistence.criteria.Expression<Long> failedExpr = cb.sum(
                    cb.<Long>selectCase()
                            .when(cb.and(
                                    cb.equal(root.get("reprocessedSuccessfully"), false),
                                    cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"),
                                    cb.greaterThan(root.get("reprocessCount").as(Integer.class), 0)
                            ), 1L)
                            .otherwise(0L)
            );

            jakarta.persistence.criteria.Expression<Long> inProgressExpr = cb.sum(
                    cb.<Long>selectCase()
                            .when(cb.and(
                                    cb.equal(root.get("reprocessedSuccessfully"), false),
                                    cb.equal(root.get("lastReprocessResult"), "IN_PROGRESS")
                            ), 1L)
                            .otherwise(0L)
            );

            cq.multiselect(pendingExpr, successExpr, failedExpr, inProgressExpr);

            try {
                Object[] result = entityManager.createQuery(cq).getSingleResult();
                pendingCount = result[0] != null ? ((Number) result[0]).longValue() : 0L;
                successCount = result[1] != null ? ((Number) result[1]).longValue() : 0L;
                failedCount = result[2] != null ? ((Number) result[2]).longValue() : 0L;
                inProgressCount = result[3] != null ? ((Number) result[3]).longValue() : 0L;
            } catch (Exception e) {
                log.error("Error computing DLT counts via single query", e);
            }

            if (loadDistinct) {
                // Determine distinct microservices (exclude microservice filter)
                Specification<DltErrorEntity> msSpec = buildDltSpecification(
                        topic, topicMode,
                        null, null,
                        status, statusMode,
                        errorType, errorTypeMode,
                        search
                );
                distinctMicroservices = findDistinctField("microserviceName", msSpec);

                // Determine distinct topics (exclude topic filter)
                Specification<DltErrorEntity> topicSpec = buildDltSpecification(
                        null, null,
                        microservice, microserviceMode,
                        status, statusMode,
                        errorType, errorTypeMode,
                        search
                );
                distinctTopics = findDistinctField("topicName", topicSpec);

                // Determine distinct error types (exclude errorType filter)
                Specification<DltErrorEntity> errorTypeSpec = buildDltSpecification(
                        topic, topicMode,
                        microservice, microserviceMode,
                        status, statusMode,
                        null, null,
                        search
                );
                distinctErrorTypes = findDistinctField("errorType", errorTypeSpec);
            }
        }

        return DltPageResponseDTO.builder()
                .items(items)
                .totalItems(totalItems)
                .totalPages(totalPages)
                .currentPage(page)
                .pageSize(size)
                .pendingCount(pendingCount)
                .successCount(successCount)
                .failedCount(failedCount)
                .inProgressCount(inProgressCount)
                .distinctMicroservices(distinctMicroservices)
                .distinctTopics(distinctTopics)
                .distinctErrorTypes(distinctErrorTypes)
                .build();
    }

    private Specification<DltErrorEntity> buildDltSpecification(
            String topic, String topicMode,
            String microservice, String microserviceMode,
            String status, String statusMode,
            String errorType, String errorTypeMode,
            String search) {
        return (root, query, cb) -> {
            List<Predicate> predicates = new ArrayList<>();

            if (topic != null && !topic.isEmpty()) {
                if ("EXCLUDE".equalsIgnoreCase(topicMode)) {
                    predicates.add(cb.notEqual(root.get("topicName"), topic));
                } else {
                    predicates.add(cb.equal(root.get("topicName"), topic));
                }
            }
            if (microservice != null && !microservice.isEmpty()) {
                if ("EXCLUDE".equalsIgnoreCase(microserviceMode)) {
                    predicates.add(cb.notEqual(root.get("microserviceName"), microservice));
                } else {
                    predicates.add(cb.equal(root.get("microserviceName"), microservice));
                }
            }
            if (errorType != null && !errorType.isEmpty()) {
                Predicate basePredicate;
                if (errorType.contains(".")) {
                    basePredicate = cb.equal(root.get("errorType"), errorType);
                } else {
                    basePredicate = cb.or(
                            cb.equal(root.get("errorType"), errorType),
                            cb.like(root.get("errorType"), "%." + errorType)
                    );
                }
                if ("EXCLUDE".equalsIgnoreCase(errorTypeMode)) {
                    predicates.add(cb.not(basePredicate));
                } else {
                    predicates.add(basePredicate);
                }
            }

            if (status != null && !status.isEmpty()) {
                Predicate statusPredicate = null;
                switch (status.toUpperCase()) {
                    case "SUCCESS":
                        statusPredicate = cb.equal(root.get("reprocessedSuccessfully"), true);
                        break;
                    case "IN_PROGRESS":
                        statusPredicate = cb.and(
                            cb.equal(root.get("reprocessedSuccessfully"), false),
                            cb.equal(root.get("lastReprocessResult"), "IN_PROGRESS")
                        );
                        break;
                    case "FAILED":
                        statusPredicate = cb.and(
                            cb.equal(root.get("reprocessedSuccessfully"), false),
                            cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"),
                            cb.greaterThan(root.get("reprocessCount"), 0)
                        );
                        break;
                    case "PENDING":
                        statusPredicate = cb.and(
                            cb.equal(root.get("reprocessedSuccessfully"), false),
                            cb.notEqual(cb.coalesce(root.get("lastReprocessResult"), ""), "IN_PROGRESS"),
                            cb.equal(root.get("reprocessCount"), 0)
                        );
                        break;
                }
                if (statusPredicate != null) {
                    if ("EXCLUDE".equalsIgnoreCase(statusMode)) {
                        predicates.add(cb.not(statusPredicate));
                    } else {
                        predicates.add(statusPredicate);
                    }
                }
            }

            if (search != null && !search.trim().isEmpty()) {
                String searchPattern = "%" + search.trim().toLowerCase() + "%";
                List<Predicate> searchPredicates = new ArrayList<>();
                searchPredicates.add(cb.like(cb.lower(root.get("microserviceName")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("topicName")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("errorType")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(root.get("errorMessage")), searchPattern));
                
                searchPredicates.add(cb.like(cb.lower(cb.coalesce(root.get("controlSenseId"), "")), searchPattern));
                searchPredicates.add(cb.like(cb.lower(cb.coalesce(root.get("originalValue"), "")), searchPattern));
                
                try {
                    Long idSearch = Long.parseLong(search.trim());
                    searchPredicates.add(cb.equal(root.get("id"), idSearch));
                } catch (NumberFormatException e) {
                    // Ignore
                }

                predicates.add(cb.or(searchPredicates.toArray(new Predicate[0])));
            }

            return cb.and(predicates.toArray(new Predicate[0]));
        };
     }

    private List<String> findDistinctField(String fieldName, Specification<DltErrorEntity> spec) {
        CriteriaBuilder cb = entityManager.getCriteriaBuilder();
        CriteriaQuery<String> cq = cb.createQuery(String.class);
        Root<DltErrorEntity> root = cq.from(DltErrorEntity.class);

        cq.select(root.get(fieldName)).distinct(true);

        Predicate specPredicate = spec.toPredicate(root, cq, cb);
        Predicate notNullPredicate = cb.isNotNull(root.get(fieldName));

        if (specPredicate != null) {
            cq.where(cb.and(specPredicate, notNullPredicate));
        } else {
            cq.where(notNullPredicate);
        }

        cq.orderBy(cb.asc(root.get(fieldName)));

        return entityManager.createQuery(cq).getResultList();
    }

    public boolean checkHeaderExists(String headerType) {
        if (headerType == null || headerType.trim().isEmpty()) {
            return false;
        }
        return metricsRepository.existsByOriginalTypeHeaderId(headerType.trim());
    }
}