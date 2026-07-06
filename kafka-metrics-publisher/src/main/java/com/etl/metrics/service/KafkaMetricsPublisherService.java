package com.etl.metrics.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
@Slf4j
public class KafkaMetricsPublisherService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topicReceived;
    private final String topicSuccess;
    private final String topicDlt;
    private String microserviceName = "unknown";

    public KafkaMetricsPublisherService(KafkaTemplate<String, Object> kafkaTemplate) {
        this(kafkaTemplate, "metrics.received", "metrics.success", "metrics.dlt");
    }

    public KafkaMetricsPublisherService(KafkaTemplate<String, Object> kafkaTemplate,
                                         String topicReceived, String topicSuccess, String topicDlt) {
        this.kafkaTemplate = kafkaTemplate;
        this.topicReceived = topicReceived;
        this.topicSuccess = topicSuccess;
        this.topicDlt = topicDlt;
        log.info("KafkaMetricsPublisherService initialized");
    }

    public void setMicroserviceName(String microserviceName) {
        this.microserviceName = microserviceName;
    }

    public void publishReceived(String topic, String typeIdHeader) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "received");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("timestamp", System.currentTimeMillis());

            ProducerRecord<String, Object> record = new ProducerRecord<>(
                    topicReceived, topic, event);

            if (typeIdHeader != null) {
                record.headers().add("__OriginalTypeId__", typeIdHeader.getBytes());
            }
            kafkaTemplate.send(record);

            log.debug("Published RECEIVED event for topic: {}", topic);

        } catch (Exception e) {
            log.error("Error publishing RECEIVED event: {}", e.getMessage(), e);
        }
    }

    public void publishSuccess(String topic, Long dltId, String typeIdHeaderSend, long processingTimeMs) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "success");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("processingTimeMs", processingTimeMs);
            event.put("timestamp", System.currentTimeMillis());

            ProducerRecord<String, Object> record = new ProducerRecord<>(topicSuccess, topic, event);
            if (typeIdHeaderSend != null) {
                record.headers().add("__OriginalTypeId__", typeIdHeaderSend.getBytes());
            }

            if (dltId != null) {
                record.headers().add("dlt-id", dltId.toString().getBytes());
            }

            kafkaTemplate.send(record);
            log.debug("Published SUCCESS event for topic: {}", topic);

        } catch (Exception e) {
            log.error("Error publishing SUCCESS event: {}", e.getMessage(), e);
        }
    }

    public void publishDLT(String topic, int attempts, String errorType,
                           String errorMessage, String recordKey, Object originalValue, Long dltId) {
        try {
            Map<String, Object> event = new HashMap<>();
            event.put("eventType", "dlt");
            event.put("microservice", microserviceName);
            event.put("topic", topic);
            event.put("attempts", attempts);
            event.put("errorType", errorType);
            event.put("errorMessage", errorMessage);
            event.put("recordKey", recordKey);
            event.put("timestamp", System.currentTimeMillis());
            event.put("originalValue", originalValue);

            ProducerRecord<String, Object> record = new ProducerRecord<>(topicDlt, topic, event);

            if (dltId != null) {
                record.headers().add("dlt-id", dltId.toString().getBytes());
            }

            kafkaTemplate.send(record);
            log.warn("Published DLT event for topic: {}, errorType: {}", topic, errorType);

        } catch (Exception e) {
            log.error("Error publishing DLT event: {}", e.getMessage(), e);
        }
    }
}
