package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import pe.ms4m.kafka.etl.metrics.dto.ApiResponse;
import pe.ms4m.kafka.etl.metrics.dto.ReprocessResult;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;
import pe.ms4m.kafka.etl.metrics.repository.DltErrorsRepository;

import java.nio.charset.StandardCharsets;

@Service
@Slf4j
@RequiredArgsConstructor
public class DltReprocessService {

    @Qualifier("byteArrayKafkaTemplate")
    private final KafkaTemplate<String, byte[]> kafkaTemplate;

    private final DltErrorsRepository dltErrorsRepository;

    public ApiResponse<ReprocessResult> reprocess(Long errorDLTId) throws JsonProcessingException, ClassNotFoundException {

        try {
            // Get entity error
            DltErrorEntity errorDltEntity = dltErrorsRepository.findById(errorDLTId).orElse(null);

            // Validate if conflicts exists and is not reprocessed
            //validateReprocess(errorDltEntity);

            if (errorDltEntity == null) {
                String errorMsg = String.format("Error DLT not found in Reprocess, with id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiResponse.error(errorMsg, "DLT_NOT_FOUND");
            }

            if ("SUCCESS".equals(errorDltEntity.getLastReprocessResult())) {
                String errorMsg = String.format("Error DLT already successfully reprocessed with id: %s", errorDLTId);
                log.warn(errorMsg);
                return ApiResponse.error(errorMsg, "ALREADY_REPROCESSED");
            }

            if (errorDltEntity.getOriginalValue() == null || errorDltEntity.getOriginalValue().isEmpty()) {
                String errorMsg = String.format("Error DLT has no original value to reprocess. id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiResponse.error(errorMsg, "INVALID_DATA");
            }

            if (errorDltEntity.getOriginalTypeHeaderId() == null) {
                String errorMsg = String.format("Error DLT has no type header to reprocess. id: %s", errorDLTId);
                log.error(errorMsg);
                return ApiResponse.error(errorMsg, "INVALID_DATA");
            }

            // Build record
            ProducerRecord<String, byte[]> record = getStringProducerRecord(errorDltEntity);

            // Increment reprocess count
            dltErrorsRepository.incrementReprocessCount(errorDltEntity.getId());

            // Update reprocess status
            dltErrorsRepository.updateReprocessStatus(errorDltEntity.getId(), "IN_PROGRESS", false);

            // Send reprocessed message
            kafkaTemplate.send(record);

            // Build response
            ReprocessResult result = ReprocessResult.builder()
                    .dltId(errorDltEntity.getId())
                    .topic(errorDltEntity.getTopicName())
                    .controlSenseId(errorDltEntity.getControlSenseId())
                    .originalTypeHeaderId(errorDltEntity.getOriginalTypeHeaderId())
                    .build();

            return ApiResponse.success(result, "DLT error reprocessed successfully");

        } catch (Exception e) {
            String errorMsg = String.format("Error reprocessing DLT with id: %s", errorDLTId);
            log.error(errorMsg, e);
            return ApiResponse.error(errorMsg, "UNKNOWN_ERROR");
        }
    }

    private static ProducerRecord<String, byte[]> getStringProducerRecord(DltErrorEntity errorDltEntity) {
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
        return record;
    }

    private ApiResponse validateReprocess(DltErrorEntity errorDltEntity) {

        Long errorDLTId = errorDltEntity.getId();

        if (errorDltEntity == null) {
            String errorMsg = String.format("Error DLT not found in Reprocess, with id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiResponse.error(errorMsg, "DLT_NOT_FOUND");
        }

        if ("SUCCESS".equals(errorDltEntity.getLastReprocessResult())) {
            String errorMsg = String.format("Error DLT already successfully reprocessed with id: %s", errorDLTId);
            log.warn(errorMsg);
            return ApiResponse.error(errorMsg, "ALREADY_REPROCESSED");
        }

        if (errorDltEntity.getOriginalValue() == null || errorDltEntity.getOriginalValue().isEmpty()) {
            String errorMsg = String.format("Error DLT has no original value to reprocess. id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiResponse.error(errorMsg, "INVALID_DATA");
        }

        if (errorDltEntity.getOriginalTypeHeaderId() == null) {
            String errorMsg = String.format("Error DLT has no type header to reprocess. id: %s", errorDLTId);
            log.error(errorMsg);
            return ApiResponse.error(errorMsg, "INVALID_DATA");
        }
        return null;
    }
}
