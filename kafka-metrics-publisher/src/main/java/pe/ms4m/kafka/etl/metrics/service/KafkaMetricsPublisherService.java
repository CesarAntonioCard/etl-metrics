package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
public class KafkaMetricsPublisherService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Value("${spring.application.name:unknown}") // Get every ms
    private String microserviceName;

    // Constructor with non-transactional template
    public KafkaMetricsPublisherService(
            @Qualifier("nonTransactionalKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        log.info("KafkaMetricsPublisherService initialized with non-transactional template");
    }

    public void publishReceived(String topic) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "received");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("timestamp", System.currentTimeMillis());

            //String json = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("metrics.received", topic, event);
            log.debug("Published RECEIVED event for topic: {}", topic);
        } catch (Exception e) {
            log.error("Error publishing RECEIVED event: {}", e.getMessage(), e);
        }
    }

    public void publishSuccess(String topic, long processingTimeMs) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "success");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("processingTimeMs", processingTimeMs);
            event.put("timestamp", System.currentTimeMillis());

            //String json = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("metrics.success", topic, event);
            log.debug("Published SUCCESS event for topic: {}", topic);
        } catch (Exception e) {
            log.error("Error publishing SUCCESS event: {}", e.getMessage(), e);
        }
    }

    public void publishDLT(String topic, int attempts, String errorType,
                           String errorMessage, String rowC4MId, boolean printTextCSId) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "dlt");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("attempts", attempts);
            event.put("errorType", errorType);
            event.put("errorMessage", errorMessage);
            event.put("controlSenseId", rowC4MId);
            event.put("printTextCSId", printTextCSId);
            event.put("timestamp", System.currentTimeMillis());

            String json = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("metrics.dlt", topic, event);
            log.warn("Published DLT event for topic: {}, errorType: {}", topic, errorType);
        } catch (Exception e) {
            log.error("Error publishing DLT event: {}", e.getMessage(), e);
        }
    }
}