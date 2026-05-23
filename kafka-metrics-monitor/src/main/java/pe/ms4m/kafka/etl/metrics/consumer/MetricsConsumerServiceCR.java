package pe.ms4m.kafka.etl.metrics.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.event.DLTMetricsEvent;
import pe.ms4m.kafka.etl.metrics.event.ReceivedEvent;
import pe.ms4m.kafka.etl.metrics.event.SuccessEvent;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

@Component
@RequiredArgsConstructor
@Slf4j
public class MetricsConsumerServiceCR {

    private final MicroserviceTopicMetricsRepository metricsRepository;
    private final DltErrorsRepository dltErrorsRepository;

    private final ObjectMapper mapper = new ObjectMapper();


    @KafkaListener(topics = "metrics.received", concurrency = "3", containerFactory = "kafkaListenerContainerFactory")
    public void consumeReceived(ConsumerRecord<String, String> record, Acknowledgment ack) {
        try {
            try {
                String value = record.value();

                // Log del JSON crudo
                log.info("RAW JSON RECEIVED: {}", value);

                String cleanedValue = value;
                if (value != null && value.startsWith("\"") && value.endsWith("\"")) {
                    cleanedValue = value.substring(1, value.length() - 1);
                    cleanedValue = cleanedValue.replace("\\\"", "\"");
                    log.debug("Cleaned JSON: {}", cleanedValue);
                }

                JsonNode node = mapper.readTree(cleanedValue);

                // Verificar campos disponibles
                log.info("Fields in JSON: {}", node.fieldNames());

                String microservice = node.has("microservice") ? node.get("microservice").asText() : "MISSING";
                String topic = node.has("topic") ? node.get("topic").asText() : "MISSING";

                log.info("Parsed: microservice={}, topic={}", microservice, topic);

                metricsRepository.incrementReceived(microservice, topic);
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

            metricsRepository.incrementSuccess(microservice, topic);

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
            boolean printTextCSId = node.get("printTextCSId").asBoolean();
            String valueRowC4MIdentifier = node.has("controlSenseId") ? node.get("controlSenseId").asText() : null;
            Long timestamp = node.get("timestamp").asLong();

            log.warn("DLT event: microservice={}, topic={}, errorType={}, csid={}",
                    microservice, topic, errorType, valueRowC4MIdentifier);

            // Increment counter DLT
            metricsRepository.incrementDlt(microservice, topic);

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
                    .microserviceName(microservice)
                    .topicName(topic)
                    .errorType(errorType)
                    .errorMessage(formattedMessage)
                    .controlSenseId(valueRowC4MIdentifier)
                    .occurredAt(LocalDateTime.ofInstant(
                            Instant.ofEpochMilli(timestamp),
                            ZoneId.systemDefault()))
                    .build();

            dltErrorsRepository.save(error);

            ack.acknowledge();
        } catch (Exception e) {
            log.error("Error processing DLT event: {}", e.getMessage(), e);
        }
    }
}