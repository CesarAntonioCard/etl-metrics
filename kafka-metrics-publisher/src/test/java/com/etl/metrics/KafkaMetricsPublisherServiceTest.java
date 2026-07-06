package com.etl.metrics;

import com.etl.metrics.service.KafkaMetricsPublisherService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;


import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class KafkaMetricsPublisherServiceTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private KafkaMetricsPublisherService service;

    @BeforeEach
    void setUp() {
        service = new KafkaMetricsPublisherService(kafkaTemplate, "metrics.received", "metrics.success", "metrics.dlt");
        service.setMicroserviceName("test-app");
    }

    @Test
    void publishReceived_sendsEventToCorrectTopic() {
        service.publishReceived("input-topic", "com.example.MyType");

        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.captor();
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, Object> record = captor.getValue();
        assertEquals("metrics.received", record.topic());
        assertEquals("input-topic", record.key());

        @SuppressWarnings("unchecked")
        Map<String, Object> value = (Map<String, Object>) record.value();
        assertEquals("received", value.get("eventType"));
        assertEquals("test-app", value.get("microservice"));
        assertEquals("input-topic", value.get("topic"));
        assertNotNull(value.get("timestamp"));
    }

    @Test
    void publishSuccess_sendsEvent() {
        service.publishSuccess("input-topic", null, "com.example.MyType", 150L);

        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.captor();
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, Object> record = captor.getValue();
        assertEquals("metrics.success", record.topic());

        @SuppressWarnings("unchecked")
        Map<String, Object> value = (Map<String, Object>) record.value();
        assertEquals("success", value.get("eventType"));
        assertEquals(150L, value.get("processingTimeMs"));
    }

    @Test
    void publishDLT_sendsEventWithErrorDetails() {
        service.publishDLT("input-topic", 3, "TIMEOUT", "Connection timed out", "rec-123", "{}", null);

        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.captor();
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, Object> record = captor.getValue();
        assertEquals("metrics.dlt", record.topic());

        @SuppressWarnings("unchecked")
        Map<String, Object> value = (Map<String, Object>) record.value();
        assertEquals("dlt", value.get("eventType"));
        assertEquals("TIMEOUT", value.get("errorType"));
        assertEquals("rec-123", value.get("recordKey"));
        assertEquals(3, value.get("attempts"));
    }

    @Test
    void publishDLT_includesDltIdHeaderWhenProvided() {
        service.publishDLT("input-topic", 1, "ERROR", "msg", null, "{}", 42L);

        ArgumentCaptor<ProducerRecord<String, Object>> captor = ArgumentCaptor.captor();
        verify(kafkaTemplate).send(captor.capture());

        ProducerRecord<String, Object> record = captor.getValue();
        assertNotNull(record.headers().lastHeader("dlt-id"));
        assertEquals("42", new String(record.headers().lastHeader("dlt-id").value()));
    }
}
