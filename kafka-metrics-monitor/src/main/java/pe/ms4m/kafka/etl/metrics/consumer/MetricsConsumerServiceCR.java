package pe.ms4m.kafka.etl.metrics.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.LevelRunsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;
import pe.ms4m.kafka.etl.metrics.service.SseService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.*;

@Component
@RequiredArgsConstructor
@Slf4j
public class MetricsConsumerServiceCR {

    private final MicroserviceTopicMetricsRepository metricsRepository;
    private final DltErrorsRepository dltErrorsRepository;
    private final LevelRunsRepository levelRunsRepository;
    private final SseService sseService;
    private final ObjectMapper mapper;

    private void updateActiveRunRealTime(long maxTimestamp) {
        if (maxTimestamp <= 0) return;
        try {
            List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
            if (!activeRuns.isEmpty()) {
                LevelRunEntity run = activeRuns.get(0);
                LocalDateTime eventTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(maxTimestamp), ZoneId.systemDefault());
                if (eventTime.isAfter(run.getStartTime())) {
                    if (run.getRealEndTime() == null || eventTime.isAfter(run.getRealEndTime())) {
                        run.setRealEndTime(eventTime);
                        long durationSecs = java.time.Duration.between(run.getStartTime(), eventTime).getSeconds();
                        run.setRealDuration(Math.max(0L, durationSecs));
                        levelRunsRepository.save(run);
                        log.debug("Updated active level run real end time to {} and duration to {}s", eventTime, durationSecs);
                    }
                }
            }
        } catch (Exception e) {
            log.error("Error updating active level run real time: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "metrics.received", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeReceived(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        try {
            Map<String, Long> batchCounts = new HashMap<>();
            Map<String, String> keyToMicroservice = new HashMap<>();
            Map<String, String> keyToTopic = new HashMap<>();
            Map<String, String> keyToHeader = new HashMap<>();
            Map<String, Long> keyToMaxTimestamp = new HashMap<>();

            List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
            String topicFilter = "TODOS";
            if (!activeRuns.isEmpty()) {
                topicFilter = activeRuns.get(0).getTopicFilter();
                if (topicFilter == null) {
                    topicFilter = "TODOS";
                }
            }
            long activeRunMaxTimestamp = 0L;

            for (ConsumerRecord<String, String> record : records) {
                try {
                    String value = record.value();
                    String cleanedValue = value;
                    if (value != null && value.startsWith("\"") && value.endsWith("\"")) {
                        cleanedValue = value.substring(1, value.length() - 1);
                        cleanedValue = cleanedValue.replace("\\\"", "\"");
                    }

                    JsonNode node = mapper.readTree(cleanedValue);

                    String originalTypeHeaderIdSave = null;
                    Header originalTypeHeaderIdReceived = record.headers().lastHeader("__OriginalTypeId__");
                    if (originalTypeHeaderIdReceived != null) {
                        originalTypeHeaderIdSave = new String(originalTypeHeaderIdReceived.value());
                    }

                    String microservice = node.has("microservice") ? node.get("microservice").asText() : "MISSING";
                    String topic = node.has("topic") ? node.get("topic").asText() : "MISSING";
                    long timestamp = node.has("timestamp") ? node.get("timestamp").asLong() : 0L;
                    if (timestamp == 0L) {
                        timestamp = record.timestamp();
                    }

                    String key = microservice + "|" + topic + "|" + (originalTypeHeaderIdSave != null ? originalTypeHeaderIdSave : "");
                    batchCounts.merge(key, 1L, Long::sum);
                    keyToMicroservice.put(key, microservice);
                    keyToTopic.put(key, topic);
                    keyToHeader.put(key, originalTypeHeaderIdSave);
                    keyToMaxTimestamp.merge(key, timestamp, Math::max);

                    if (timestamp > 0L) {
                        boolean matchesFilter = "TODOS".equals(topicFilter) || 
                            ("READ".equals(topicFilter) && topic != null && topic.toLowerCase().contains("read"));
                        if (matchesFilter) {
                            activeRunMaxTimestamp = Math.max(activeRunMaxTimestamp, timestamp);
                        }
                    }

                } catch (Exception e) {
                    log.error("Error parsing received event in batch loop: {}", e.getMessage(), e);
                }
            }

            batchCounts.forEach((key, count) -> {
                String microservice = keyToMicroservice.get(key);
                String topic = keyToTopic.get(key);
                String header = keyToHeader.get(key);
                Long maxTimestamp = keyToMaxTimestamp.get(key);
                try {
                    log.debug("Received batch increment: microservice={}, topic={}, count={}", microservice, topic, count);
                    metricsRepository.incrementReceivedBatch(microservice, topic, count, header, maxTimestamp);
                } catch (Exception e) {
                    log.error("Error incrementing received batch in DB: {}", e.getMessage(), e);
                }
            });

            if (activeRunMaxTimestamp > 0L) {
                updateActiveRunRealTime(activeRunMaxTimestamp);
            }

            Set<String> uniqueMicroservices = new HashSet<>(keyToMicroservice.values());
            for (String microservice : uniqueMicroservices) {
                sseService.broadcast("received", microservice);
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing received batch: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "metrics.success", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeSuccess(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        try {
            Map<String, Long> batchCounts = new HashMap<>();
            Map<String, String> keyToMicroservice = new HashMap<>();
            Map<String, String> keyToTopic = new HashMap<>();
            Map<String, String> keyToHeader = new HashMap<>();
            Map<String, Long> keyToMaxTimestamp = new HashMap<>();

            List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
            String topicFilter = "TODOS";
            if (!activeRuns.isEmpty()) {
                topicFilter = activeRuns.get(0).getTopicFilter();
                if (topicFilter == null) {
                    topicFilter = "TODOS";
                }
            }
            long activeRunMaxTimestamp = 0L;

            List<Long> dltIdsToSuccess = new ArrayList<>();
            Set<String> reprocessCountTopics = new HashSet<>();
            Set<String> dltSuccessMicroservices = new HashSet<>();

            for (ConsumerRecord<String, String> record : records) {
                try {
                    String value = record.value();
                    JsonNode node = mapper.readTree(value);

                    String microservice = node.get("microservice").asText();
                    String topic = node.get("topic").asText();
                    long timestamp = node.has("timestamp") ? node.get("timestamp").asLong() : 0L;
                    if (timestamp == 0L) {
                        timestamp = record.timestamp();
                    }

                    String originalTypeHeaderId = null;
                    Header typeHeaderId = record.headers().lastHeader("__OriginalTypeId__");
                    if (typeHeaderId != null) {
                        originalTypeHeaderId = new String(typeHeaderId.value());
                    }

                    String key = microservice + "|" + topic + "|" + (originalTypeHeaderId != null ? originalTypeHeaderId : "");
                    batchCounts.merge(key, 1L, Long::sum);
                    keyToMicroservice.put(key, microservice);
                    keyToTopic.put(key, topic);
                    keyToHeader.put(key, originalTypeHeaderId);
                    keyToMaxTimestamp.merge(key, timestamp, Math::max);

                    if (timestamp > 0L) {
                        boolean matchesFilter = "TODOS".equals(topicFilter) || 
                            ("READ".equals(topicFilter) && topic != null && topic.toLowerCase().contains("read"));
                        if (matchesFilter) {
                            activeRunMaxTimestamp = Math.max(activeRunMaxTimestamp, timestamp);
                        }
                    }

                    Header dltIdHeader = record.headers().lastHeader("dlt-id");
                    if (dltIdHeader != null) {
                        Long dltId = Long.valueOf(new String(dltIdHeader.value()));
                        dltIdsToSuccess.add(dltId);
                        reprocessCountTopics.add(topic);
                        dltSuccessMicroservices.add(microservice);
                    }

                } catch (Exception e) {
                    log.error("Error parsing success event in batch loop: {}", e.getMessage(), e);
                }
            }

            batchCounts.forEach((key, count) -> {
                String microservice = keyToMicroservice.get(key);
                String topic = keyToTopic.get(key);
                String header = keyToHeader.get(key);
                Long maxTimestamp = keyToMaxTimestamp.get(key);
                try {
                    log.debug("Success batch increment: microservice={}, topic={}, count={}", microservice, topic, count);
                    metricsRepository.incrementSuccessBatch(microservice, topic, count, header, maxTimestamp);
                } catch (Exception e) {
                    log.error("Error incrementing success batch in DB: {}", e.getMessage(), e);
                }
            });

            if (activeRunMaxTimestamp > 0L) {
                updateActiveRunRealTime(activeRunMaxTimestamp);
            }

            if (!dltIdsToSuccess.isEmpty()) {
                try {
                    log.info("Updating success batch for DLT IDs: {}", dltIdsToSuccess);
                    dltErrorsRepository.updateReprocessStatusBatch(dltIdsToSuccess, "SUCCESS", true);
                } catch (Exception e) {
                    log.error("Error updating reprocess status batch in DB: {}", e.getMessage(), e);
                }
                for (String ms : dltSuccessMicroservices) {
                    sseService.broadcast("dlt", ms);
                }
            }

            for (String topic : reprocessCountTopics) {
                try {
                    metricsRepository.incrementSuccessReprocessCount(topic);
                } catch (Exception e) {
                    log.error("Error incrementing success reprocess count: {}", e.getMessage(), e);
                }
            }

            Set<String> uniqueMicroservices = new HashSet<>(keyToMicroservice.values());
            for (String microservice : uniqueMicroservices) {
                sseService.broadcast("success", microservice);
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing success batch: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "metrics.dlt", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeDLT(List<ConsumerRecord<String, String>> records, Acknowledgment ack) {
        try {
            List<DltErrorEntity> errorsToSave = new ArrayList<>();
            Map<String, Long> batchDltCounts = new HashMap<>(); // key -> count
            Map<String, String> keyToMicroservice = new HashMap<>();
            Map<String, String> keyToTopic = new HashMap<>();
            Map<String, String> keyToHeader = new HashMap<>();
            Map<String, Long> keyToMaxTimestamp = new HashMap<>();

            List<LevelRunEntity> activeRuns = levelRunsRepository.findByStatus("PROCESANDO");
            String topicFilter = "TODOS";
            if (!activeRuns.isEmpty()) {
                topicFilter = activeRuns.get(0).getTopicFilter();
                if (topicFilter == null) {
                    topicFilter = "TODOS";
                }
            }
            long activeRunMaxTimestamp = 0L;

            for (ConsumerRecord<String, String> record : records) {
                try {
                    String value = record.value();
                    JsonNode node = mapper.readTree(value);

                    String microservice = node.get("microservice").asText();
                    String topic = node.get("topic").asText();
                    String errorType = node.get("errorType").asText();
                    String errorMessage = node.get("errorMessage").asText();
                    errorType = errorType != null && errorType.length() > 700 ? errorType.substring(0, 699) : errorType;
                    boolean printTextCSId = node.get("printTextCSId").asBoolean();
                    String valueRowC4MIdentifier = node.has("controlSenseId") ? node.get("controlSenseId").asText() : null;
                    long timestamp = node.has("timestamp") ? node.get("timestamp").asLong() : 0L;
                    if (timestamp == 0L) {
                        timestamp = record.timestamp();
                    }

                    log.warn("DLT event: microservice={}, topic={}, errorType={}, csid={}",
                            microservice, topic, errorType, valueRowC4MIdentifier);

                    JsonNode originalValueNode = node.get("originalValue");
                    String originalValue = originalValueNode != null ? mapper.writeValueAsString(originalValueNode) : null;

                    Long originalDltId = null;
                    Integer reprocessCount = 0;
                    Header dltIdHeader = record.headers().lastHeader("dlt-id");
                    if (dltIdHeader != null) {
                        originalDltId = Long.valueOf(new String(dltIdHeader.value()));
                        log.warn("DLT event with dlt-id header: {} -> marking original as FAILED", originalDltId);
                        reprocessCount = dltErrorsRepository.findReprocessCountById(originalDltId).orElse(0);
                    }

                    // Resolve the original header type ID
                    String originalTypeHeaderId = metricsRepository.findOriginalHeaderTypeByTopicName(topic);

                    if (dltIdHeader == null) {
                        String key = microservice + "|" + topic + "|" + (originalTypeHeaderId != null ? originalTypeHeaderId : "");
                        batchDltCounts.merge(key, 1L, Long::sum);
                        keyToMicroservice.put(key, microservice);
                        keyToTopic.put(key, topic);
                        keyToHeader.put(key, originalTypeHeaderId);
                        keyToMaxTimestamp.merge(key, timestamp, Math::max);
                    }

                    if (timestamp > 0L) {
                        boolean matchesFilter = "TODOS".equals(topicFilter) || 
                            ("READ".equals(topicFilter) && topic != null && topic.toLowerCase().contains("read"));
                        if (matchesFilter) {
                            activeRunMaxTimestamp = Math.max(activeRunMaxTimestamp, timestamp);
                        }
                    }

                    String keyCSIDPrinted = printTextCSId ? "csid" : valueRowC4MIdentifier != null ? "csid2" : "null";
                    String formattedMessage = String.format("[%s] [%s: %s] %s",
                            microservice,
                            keyCSIDPrinted,
                            valueRowC4MIdentifier != null ? valueRowC4MIdentifier : "null",
                            errorMessage
                    );

                    DltErrorEntity error = null;
                    if (originalDltId != null) {
                        DltErrorEntity existing = dltErrorsRepository.findById(originalDltId).orElse(null);
                        if (existing != null) {
                            if (originalTypeHeaderId == null || originalTypeHeaderId.trim().isEmpty()) {
                                originalTypeHeaderId = existing.getOriginalTypeHeaderId();
                            }
                            existing.setErrorType(errorType);
                            existing.setErrorMessage(formattedMessage);
                            existing.setLastReprocessedAt(LocalDateTime.now());
                            existing.setReprocessedSuccessfully(false);
                            existing.setLastReprocessResult("FAILED");
                            existing.setTopicName(topic);
                            existing.setReprocessCount(reprocessCount);
                            existing.setOccurredAt(LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.systemDefault()));
                            existing.setOriginalTypeHeaderId(originalTypeHeaderId);
                            if (originalValue != null && !originalValue.trim().isEmpty()) {
                                existing.setOriginalValue(originalValue);
                            }
                            error = existing;

                            sseService.broadcast("dlt", existing);
                        }
                    }

                    if (error == null) {
                        error = DltErrorEntity.builder()
                                .id(originalDltId)
                                .microserviceName(microservice)
                                .topicName(topic)
                                .errorType(errorType)
                                .errorMessage(formattedMessage)
                                .controlSenseId(valueRowC4MIdentifier)
                                .originalTypeHeaderId(originalTypeHeaderId)
                                .originalValue(originalValue)
                                .occurredAt(LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.systemDefault()))
                                .reprocessCount(reprocessCount)
                                .lastReprocessedAt(originalDltId == null ? null : LocalDateTime.now())
                                .reprocessedSuccessfully(false)
                                .lastReprocessResult(originalDltId == null ? "PENDING" : "FAILED")
                                .build();
                    }

                    errorsToSave.add(error);

                } catch (Exception e) {
                    log.error("Error parsing DLT event in batch loop: {}", e.getMessage(), e);
                }
            }

            if (!errorsToSave.isEmpty()) {
                try {
                    List<DltErrorEntity> savedErrors = dltErrorsRepository.saveAll(errorsToSave);
                    for (DltErrorEntity saved : savedErrors) {
                        if (saved.getErrorMessage() != null && !saved.getErrorMessage().startsWith("[dtl-id:")) {
                            String errorMessageUpdated = String.format("[dtl-id: %s] %s", saved.getId(), saved.getErrorMessage());
                            saved.setErrorMessage(errorMessageUpdated);
                        }
                    }
                    dltErrorsRepository.saveAll(savedErrors);
                } catch (Exception e) {
                    log.error("Error saving DLT entities batch: {}", e.getMessage(), e);
                }
            }

            batchDltCounts.forEach((key, count) -> {
                String microservice = keyToMicroservice.get(key);
                String topic = keyToTopic.get(key);
                String header = keyToHeader.get(key);
                Long maxTimestamp = keyToMaxTimestamp.get(key);
                try {
                    metricsRepository.incrementDltBatch(microservice, topic, count, header, maxTimestamp);
                } catch (Exception e) {
                    log.error("Error incrementing DLT batch count: {}", e.getMessage(), e);
                }
            });

            if (activeRunMaxTimestamp > 0L) {
                updateActiveRunRealTime(activeRunMaxTimestamp);
            }

            Set<String> uniqueMicroservices = new HashSet<>(keyToMicroservice.values());
            if (uniqueMicroservices.isEmpty()) {
                for (DltErrorEntity error : errorsToSave) {
                    uniqueMicroservices.add(error.getMicroserviceName());
                }
            }
            for (String microservice : uniqueMicroservices) {
                sseService.broadcast("dlt", microservice);
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing DLT batch: {}", e.getMessage(), e);
        }
    }
}