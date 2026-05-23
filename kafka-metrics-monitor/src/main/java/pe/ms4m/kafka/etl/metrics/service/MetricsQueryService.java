package pe.ms4m.kafka.etl.metrics.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.dto.*;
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
        long totalPending = totalReceived - totalSuccess - totalDlt;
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
            long msPending = msReceived - msSuccess - msDlt;
            double msSuccessRate = msReceived > 0 ? (msSuccess * 100.0 / msReceived) : 100.0;

            microservices.add(MicroserviceSummaryDTO.builder()
                    .ms(msName)
                    .received(msReceived)
                    .success(msSuccess)
                    .dlt(msDlt)
                    .pending(msPending)
                    .successRate(msSuccessRate)
                    .build());
        }

        return GlobalMetricsDTO.builder()
                .timestamp(System.currentTimeMillis())
                .totalMessagesReceived(totalReceived)
                .totalMessagesSuccessfullyProcessed(totalSuccess)
                .totalMessagesPendingProcessing(totalPending)
                .totalMessagesDLQ(totalDlt)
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
        long totalPending = totalReceived - totalSuccess - totalDlt;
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

            // Get errors for this topic (with limit of 3 messages per type)
            List<DltErrorEntity> errors = dltErrorsRepository
                    .findByMicroserviceNameAndTopicNameOrderByOccurredAtDesc(
                            microserviceName, metric.getTopicName());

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
                if (detail.getMessages().size() < 3) {
                    detail.getMessages().add(error.getErrorMessage());
                }
            }

            long success = metric.getSuccessCount();
            long received = metric.getReceivedCount();
            long dlt = metric.getDltCount();
            long pending = received - success - dlt;
            double topicSuccessRate = received > 0 ? (success * 100.0 / received) : 100.0;

            topicsDLQ.add(TopicDetailDTO.builder()
                    .topic(metric.getTopicName())
                    .received(received)
                    .success(success)
                    .dlt(dlt)
                    .pending(pending)
                    .successRate(topicSuccessRate)
                    .errorTypes(errorTypes)
                    .build());
        }

        return MicroserviceDetailDTO.builder()
                .ms(microserviceName)
                .timestamp(System.currentTimeMillis())
                .totalMessagesReceived(totalReceived)
                .totalMessagesSuccessfullyProcessed(totalSuccess)
                .totalMessagesPendingProcessing(totalPending)
                .totalMessagesDLQ(totalDlt)
                .totalTopicsReceived((int) totalTopicsReceived)
                .totalTopicsDLQ((int) totalTopicsDLQ)
                .overallSuccessRate(successRate)
                .topicsDLQ(topicsDLQ)
                .build();
    }

    /**
     * Specific topic metrics (all messages, no limit)
     */
    public TopicMetricsDTO getTopicMetrics(String topicName) {
        List<MicroserviceTopicMetricsEntity> metrics = metricsRepository.findByTopicName(topicName);

        if (metrics.isEmpty()) {
            return null;
        }

        long totalReceived = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
        long totalSuccess = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
        long totalDlt = metrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
        long totalPending = totalReceived - totalSuccess - totalDlt;
        double successRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

        // Consumer list of microservices that consume this topic
        List<String> microservices = metrics.stream()
                .map(MicroserviceTopicMetricsEntity::getMicroserviceName)
                .distinct()
                .sorted()
                .collect(Collectors.toList());

        // Get ALL errors for this topic (no limit)
        List<DltErrorEntity> errors = dltErrorsRepository.findByTopicNameOrderByOccurredAtDesc(topicName);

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
            detail.getMessages().add(error.getErrorMessage());
        }

        return TopicMetricsDTO.builder()
                .topic(topicName)
                .received(totalReceived)
                .success(totalSuccess)
                .dlt(totalDlt)
                .pending(totalPending)
                .successRate(successRate)
                .microservices(microservices)
                .errorTypes(errorTypes)
                .build();
    }

    /**
     * Get all topics
     */
    public List<TopicMetricsDTO> getAllTopics() {
        List<MicroserviceTopicMetricsEntity> allMetrics = metricsRepository.findAll();

        // Group topics by topic
        Map<String, List<MicroserviceTopicMetricsEntity>> byTopic = allMetrics.stream()
                .collect(Collectors.groupingBy(MicroserviceTopicMetricsEntity::getTopicName));

        List<TopicMetricsDTO> result = new ArrayList<>();

        for (Map.Entry<String, List<MicroserviceTopicMetricsEntity>> entry : byTopic.entrySet()) {
            String topicName = entry.getKey();
            List<MicroserviceTopicMetricsEntity> topicMetrics = entry.getValue();

            long totalReceived = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getReceivedCount).sum();
            long totalSuccess = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getSuccessCount).sum();
            long totalDlt = topicMetrics.stream().mapToLong(MicroserviceTopicMetricsEntity::getDltCount).sum();
            long totalPending = totalReceived - totalSuccess - totalDlt;
            double successRate = totalReceived > 0 ? (totalSuccess * 100.0 / totalReceived) : 100.0;

            List<String> microservices = topicMetrics.stream()
                    .map(MicroserviceTopicMetricsEntity::getMicroserviceName)
                    .distinct()
                    .sorted()
                    .collect(Collectors.toList());

            result.add(TopicMetricsDTO.builder()
                    .topic(topicName)
                    .received(totalReceived)
                    .success(totalSuccess)
                    .dlt(totalDlt)
                    .pending(totalPending)
                    .successRate(successRate)
                    .microservices(microservices)
                    .errorTypes(new LinkedHashMap<>()) // Empty errors in summary view
                    .build());
        }

        return result;
    }
}