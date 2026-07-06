package com.etl.metrics.aspect;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import com.etl.metrics.service.KafkaMetricsPublisherService;

import java.lang.reflect.Method;
import java.util.Map;

@Aspect
@Component
@Slf4j
public class KafkaMetricsAspect {

    private final KafkaMetricsPublisherService publisherService;

    @Value("${metrics.record-id-field:recordId}")
    private String recordIdFieldName;

    @Value("${metrics.record-id-field-alt:}")
    private String recordIdFieldNameAlt;

    public KafkaMetricsAspect(KafkaMetricsPublisherService publisherService) {
        this.publisherService = publisherService;
        log.info("KafkaMetricsAspect initialized");
    }

    @Around("@within(org.springframework.kafka.annotation.KafkaListener) && execution(* *(..))")
    public Object interceptKafkaListener(ProceedingJoinPoint joinPoint) throws Throwable {

        Object[] args = joinPoint.getArgs();

        if (args.length == 0 || !(args[0] instanceof ConsumerRecord)) {
            return joinPoint.proceed();
        }

        ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
        String topic = record.topic();
        String typeIdHeader = getTypeIdHeader(record);
        boolean isReprocess = isReprocess(record);
        Long dltId = isReprocess ? extractDltId(record) : null;
        Long startTime = System.currentTimeMillis();

        if (topic != null && !isReprocess) {
            publisherService.publishReceived(topic, typeIdHeader);
        }

        try {
            Object result = joinPoint.proceed();
            long processingTime = System.currentTimeMillis() - startTime;
            publisherService.publishSuccess(topic, dltId, typeIdHeader, processingTime);
            return result;

        } catch (Exception e) {
            String errorMessage = e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
            String errorType = categorizeError(e);
            String recordKey = extractRecordKey(record);

            int attempts = extractAttemptsFromException(e);

            publisherService.publishDLT(topic, attempts, errorType, errorMessage,
                    recordKey, record.value(), dltId);
        }

        return null;
    }

    private int extractAttemptsFromException(Exception e) {
        String message = e.getMessage();
        if (message != null && message.contains("after ")) {
            String[] parts = message.split("after ");
            if (parts.length > 1) {
                String attempts = parts[1].split(" ")[0];
                try {
                    return Integer.parseInt(attempts);
                } catch (NumberFormatException ignored) {}
            }
        }
        return 3;
    }

    private static boolean isReprocess(ConsumerRecord<String, Object> record) {
        Header isReprocessHeader = record.headers().lastHeader("is-reprocess");
        return isReprocessHeader != null && "true".equals(new String(isReprocessHeader.value()));
    }

    private Long extractDltId(ConsumerRecord<String, Object> record) {
        Header dltIdHeader = record.headers().lastHeader("dlt-id");
        if (dltIdHeader != null) {
            return Long.valueOf(new String(dltIdHeader.value()));
        }
        return null;
    }

    private String getTypeIdHeader(ConsumerRecord<String, Object> record) {
        Header typeIdHeaderReceived = record.headers().lastHeader("__TypeId__");
        return typeIdHeaderReceived != null ? new String(typeIdHeaderReceived.value()) : null;
    }

    private String extractRecordKey(ConsumerRecord<String, Object> consumerRecord) {
        Object value = consumerRecord.value();
        String primaryField = recordIdFieldName;
        String altField = recordIdFieldNameAlt;

        if (value instanceof Map<?,?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            Object id = map.get(primaryField);
            if (id != null) return id.toString();
            if (altField != null && !altField.isEmpty()) {
                id = map.get(altField);
                if (id != null) return id.toString();
            }
        } else {
            try {
                Method method = findGetter(value.getClass(), primaryField);
                if (method != null) {
                    Object id = method.invoke(value);
                    if (id != null) return id.toString();
                }
                if (altField != null && !altField.isEmpty()) {
                    method = findGetter(value.getClass(), altField);
                    if (method != null) {
                        Object id = method.invoke(value);
                        if (id != null) return id.toString();
                    }
                }
            } catch (Exception e) {
                log.debug("Could not extract record key from message: {}", value.getClass().getSimpleName());
            }
        }

        return null;
    }

    private Method findGetter(Class<?> clazz, String fieldName) {
        String getterName = "get" + Character.toUpperCase(fieldName.charAt(0)) + fieldName.substring(1);
        try {
            return clazz.getMethod(getterName);
        } catch (NoSuchMethodException e) {
            return null;
        }
    }

    private String categorizeError(Exception error) {
        String message = error.getCause() != null && error.getCause().getMessage() != null
                ? error.getCause().getMessage() : error.getMessage();

        if (message == null) return "UNKNOWN";

        if (message.contains("column") && message.contains("does not exist")) {
            if (message.contains("Perhaps you meant to reference the column")) {
                return "DATABASE_ERROR_COLUMN_NAME_MISMATCH";
            }
            return "DATABASE_ERROR_COLUMN_NOT_EXISTS";
        }
        if (message.contains("Timeout") || message.contains("timeout")) {
            return "TIMEOUT";
        }
        if (message.contains("Validation") || message.contains("validation")) {
            return "VALIDATION_ERROR";
        }
        if (message.contains("Connection") || message.contains("connection")) {
            return "CONNECTION_ERROR";
        }

        return error.getCause() != null ? error.getCause().getClass().getSimpleName() : "UNKNOWN";
    }
}
