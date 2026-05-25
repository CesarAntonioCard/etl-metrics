package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;
import pe.ms4m.kafka.etl.metrics.repository.MicroserviceTopicMetricsRepository;

import java.nio.charset.StandardCharsets;

@Service
@Slf4j
@RequiredArgsConstructor
public class DltReprocessService {

    @Qualifier("byteArrayKafkaTemplate")
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    private final ObjectMapper mapper = new ObjectMapper();
    private final DltErrorsRepository dltErrorsRepository;
    private final MicroserviceTopicMetricsRepository metricsRepository;

    public void reprocess(Long errorDLTId) throws JsonProcessingException, ClassNotFoundException {

        // Get error
        DltErrorEntity errorDltEntity = dltErrorsRepository.findById(errorDLTId).orElse(null);

        if (errorDltEntity == null) {
            String errorMessage = String.format("Error DLT not found in Reprocess, with id: %s", errorDLTId);
            throw new RuntimeException(errorMessage);
        }

        if (errorDltEntity.getLastReprocessResult() != null && errorDltEntity.getLastReprocessResult().equals("SUCCESS")) {
            String errorMessage = String.format("Error DLT already reprocessed, with id: {}", errorDLTId);
            throw new RuntimeException(errorMessage);
        }

        // Increment reprocess count
        dltErrorsRepository.incrementReprocessCount(errorDltEntity.getId());

        byte[] valueBytes = errorDltEntity.getOriginalValue().getBytes(StandardCharsets.UTF_8);

        // Send reprocessed message
        ProducerRecord<String, byte[]> record = new ProducerRecord<>(
                errorDltEntity.getTopicName(),  // tópic original
                errorDltEntity.getControlSenseId(),  // id original
                valueBytes  // original value
        );

        log.info("Reprocessing DLT header type: {}", errorDltEntity.getOriginalTypeHeaderId());

        // Add headers
        record.headers().add("__TypeId__", errorDltEntity.getOriginalTypeHeaderId().getBytes());
        record.headers().add("is-reprocess", "true".getBytes());
        record.headers().add("dlt-id", errorDltEntity.getId().toString().getBytes());

        kafkaTemplate.send(record);

        // Update reprocess status
        dltErrorsRepository.updateReprocessStatus(errorDltEntity.getId(), "IN_PROGRESS", false);
    }
}
