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
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;
import pe.ms4m.kafka.etl.metrics.service.SseService;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

@Component
@RequiredArgsConstructor
@Slf4j
public class MetricsConsumerServiceCR {

    private final MicroserviceTopicMetricsRepository metricsRepository;
    private final DltErrorsRepository dltErrorsRepository;
    private final SseService sseService;
    private final ObjectMapper mapper = new ObjectMapper();

    @KafkaListener(topics = "metrics.received", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeReceived(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            try {
                String value = record.value();

                // Log JSON raw
                log.info("RAW JSON RECEIVED: {}", value);

                String cleanedValue = value;
                if (value != null && value.startsWith("\"") && value.endsWith("\"")) {
                    cleanedValue = value.substring(1, value.length() - 1);
                    cleanedValue = cleanedValue.replace("\\\"", "\"");
                    log.debug("Cleaned JSON: {}", cleanedValue);
                }

                JsonNode node = mapper.readTree(cleanedValue);

                // Verify if there is a dlt-id header
                String originalTypeHeaderIdSave = null;
                Header originalTypeHeaderIdReceived = record.headers().lastHeader("__OriginalTypeId__");
                if (originalTypeHeaderIdReceived != null) {
                    originalTypeHeaderIdSave = new String(originalTypeHeaderIdReceived.value());
                }

                // Verify if fields are available
                log.info("Fields in JSON: {}", node.fieldNames());

                String microservice = node.has("microservice") ? node.get("microservice").asText() : "MISSING";
                String topic = node.has("topic") ? node.get("topic").asText() : "MISSING";

                log.info("Parsed: microservice={}, topic={}", microservice, topic);

                metricsRepository.incrementReceived(microservice, topic, originalTypeHeaderIdSave);
                sseService.broadcast("received", microservice);
                ack.acknowledge();

            } catch (Exception e) {
                log.error("Error processing received event: {}", e.getMessage(), e);
            }

        } catch (Exception e) {
            log.error("Error processing received event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "metrics.success", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeSuccess(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {

            String value = record.value();
            JsonNode node = mapper.readTree(value);

            String microservice = node.get("microservice").asText();
            String topic = node.get("topic").asText();
            Long processingTimeMs = node.get("processingTimeMs").asLong();

            log.debug("Success event: microservice={}, topic={}, time={}ms",
                    microservice, topic, processingTimeMs);

            // Verify if there is a dlt-id header
            String originalTypeHeaderId = null;
            Header typeHeaderId = record.headers().lastHeader("__OriginalTypeId__");
            if (typeHeaderId != null) {
                originalTypeHeaderId =new String(typeHeaderId.value());
            }

            // Increment counter success
            metricsRepository.incrementSuccess(microservice, topic, originalTypeHeaderId);
            sseService.broadcast("success", microservice);

            // Verify if there is a dlt-id header
            Long dltId;
            Header dltIdHeader = record.headers().lastHeader("dlt-id");
            if (dltIdHeader != null) {
                dltId = Long.valueOf(new String(dltIdHeader.value()));
                log.info("SUCCESS with dlt-id header: {}", dltId);

                // Update reprocess status
                dltErrorsRepository.updateReprocessStatus(dltId, "SUCCESS", true);

                // Increment success reprocess count
                metricsRepository.incrementSuccessReprocessCount(topic);
            }

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing success event: {}", e.getMessage(), e);
        }
    }

    @KafkaListener(topics = "metrics.dlt", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeDLT(ConsumerRecord<String, String> record, Acknowledgment ack) {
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
            long timestamp = node.get("timestamp").asLong();

            log.warn("DLT event: microservice={}, topic={}, errorType={}, csid={}",
                    microservice, topic, errorType, valueRowC4MIdentifier);

            // Extract original value
            JsonNode originalValueNode = node.get("originalValue");
            String originalValue = originalValueNode != null ? mapper.writeValueAsString(originalValueNode) : null;

            // Get original type header id
            String originalTypeHeaderId = metricsRepository.findOriginalHeaderTypeByTopicName(topic);

            // Validate if there is a dlt-id header
            Long originalDltId = null;
            Integer reprocessCount = 0;
            Header dltIdHeader = record.headers().lastHeader("dlt-id");
            if (dltIdHeader != null) {
                originalDltId = Long.valueOf(new String(dltIdHeader.value()));
                log.warn("DLT event with dlt-id header: {} -> marking original as FAILED", originalDltId);

                // Update reprocess status
                reprocessCount = dltErrorsRepository.findReprocessCountById(originalDltId).orElse(0);

            } else {
                // Increment counter DLT (original)
                metricsRepository.incrementDlt(microservice, topic, originalTypeHeaderId);
            }

            String keyCSIDPrinted = printTextCSId ? "csid" : valueRowC4MIdentifier != null ? "csid2" : "null";
            // Format message with microservice and csid
            String formattedMessage = String.format("[%s] [%s: %s] %s",
                    microservice,
                    keyCSIDPrinted,
                    valueRowC4MIdentifier != null ? valueRowC4MIdentifier : "null",
                    errorMessage
            );

            // Save individual error
            DltErrorEntity error = DltErrorEntity.builder()
                    .id(originalDltId)
                    .microserviceName(microservice)
                    .topicName(topic)
                    .errorType(errorType)
                    .errorMessage(formattedMessage)
                    .controlSenseId(valueRowC4MIdentifier)
                    .occurredAt(LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(timestamp),
                            ZoneId.systemDefault()))
                    .originalTypeHeaderId(originalTypeHeaderId)
                    .originalValue(originalValue)
                    .occurredAt(LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.systemDefault()))
                    .reprocessCount(reprocessCount)
                    .lastReprocessedAt(originalDltId == null ? null : LocalDateTime.now())
                    .reprocessedSuccessfully(false)
                    .lastReprocessResult(originalDltId == null ? "PENDING" : "FAILED")
                    .build();

            DltErrorEntity errorDLTSaved = dltErrorsRepository.save(error);

            // Update dltId in message only if is new record
            String errorMessageUpdated =  String.format("[dtl-id: %s] %s", errorDLTSaved.getId(), errorDLTSaved.getErrorMessage());
            errorDLTSaved.setErrorMessage(errorMessageUpdated);
            dltErrorsRepository.save(errorDLTSaved);
            sseService.broadcast("dlt", microservice);

            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing DLT event: {}", e.getMessage(), e);
        }
    }
}