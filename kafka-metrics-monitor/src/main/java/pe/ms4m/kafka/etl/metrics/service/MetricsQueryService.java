package pe.ms4m.kafka.etl.metrics.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.dto.*;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusBatchResponse;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusDTO;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.entity.MicroserviceTopicMetricsEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;

import java.util.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class MetricsQueryService {

    private static final int LIMIT_ERROR_MESSAGES_SHOW = 3;
    private final MicroserviceTopicMetricsRepository metricsRepository;
    private final DltErrorsRepository dltErrorsRepository;

    /**
     * Global metrics view: summary of all microservices
     */
    public GlobalMetricsDTO getGlobalMetrics() {
        List<MicroserviceTopicMetricsEntity> allMetrics = metricsRepository.findAll();

        // Group by microservice
        Map<String, List<MicroserviceTopicMetricsEntity>> byMicroservice = allMetrics.stream()
                .collect(Collectors.groupingBy(MicroserviceTopicMetricsEntity::getMicroserviceName));

        // Totals globally
        long totalReceived = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = allMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = totalReceived - (totalSuccess + totalDLTRemaining);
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
            long msPending = msReceived - (msSuccess + msDLTRemaining);
            double msSuccessRate = msReceived > 0 ? (msSuccess * 100.0 / msReceived) : 100.0;
            long msTopics = entry.getValue().size();
            long msTopicsDlt = entry.getValue().stream().filter(e -> e.getDltCount() > 0).count();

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
                    .build());
        }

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
                .build();
    }

    /**
     * Specific microservice detail
     */
    public MicroserviceDetailDTO getMicroserviceDetail(String microserviceName) {
        List<MicroserviceTopicMetricsEntity> metrics = metricsRepository.findByMicroserviceName(microserviceName);

        if (metrics.isEmpty()) {
            return null;
        }

        long totalReceived = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = totalReceived - (totalSuccess + totalDLTRemaining);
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
            long pending = received - (success + dLTRemaining);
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
        List<MicroserviceTopicMetricsEntity> metrics = metricsRepository.findByTopicName(topicName);

        if (metrics.isEmpty()) {
            return null;
        }

        long totalReceived = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalReprocessedSuccessfully = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessReprocessCount).sum();
        long totalDLTRemaining = totalDlt - totalReprocessedSuccessfully;
        long totalPending = totalReceived - (totalSuccess + totalDLTRemaining);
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
            long totalPending = totalReceived - (totalSuccess + totalDLTRemaining);
            double successRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

            List<String> microservices = topicMetrics.stream()
                    .map(MicroserviceTopicMetricsEntity::getMicroserviceName)
                    .distinct()
                    .sorted()
                    .collect(Collectors.toList());

            // Get ALL errors for this topic (limit)
            List<DltErrorEntity> errors = dltErrorsRepository.findByTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(topicName);
            Map<String, ErrorTypeDetailDTO> errorTypes = getStringErrorTypeDetailDTOMap(errors, true);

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
     * Get all pending DLT errors, optionally filtered by topic or microservice
     */
    public List<DltStatusDTO> getPendingDltErrors(String topic, String microservice) {
        List<DltErrorEntity> errors;
        if (topic != null && !topic.isEmpty() && microservice != null && !microservice.isEmpty()) {
            errors = dltErrorsRepository.findByMicroserviceNameAndTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(microservice, topic);
        } else if (topic != null && !topic.isEmpty()) {
            errors = dltErrorsRepository.findByTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(topic);
        } else if (microservice != null && !microservice.isEmpty()) {
            errors = dltErrorsRepository.findByMicroserviceNameAndReprocessedSuccessfullyFalse(microservice);
            errors = new ArrayList<>(errors); // ensure list is mutable for sorting
            errors.sort(Comparator.comparing(DltErrorEntity::getOccurredAt).reversed());
        } else {
            errors = dltErrorsRepository.findByReprocessedSuccessfullyFalse();
            errors = new ArrayList<>(errors); // ensure list is mutable for sorting
            errors.sort(Comparator.comparing(DltErrorEntity::getOccurredAt).reversed());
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
                        .build())
                .collect(Collectors.toList());
    }
}