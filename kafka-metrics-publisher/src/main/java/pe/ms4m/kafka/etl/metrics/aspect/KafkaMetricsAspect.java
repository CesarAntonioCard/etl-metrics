package pe.ms4m.kafka.etl.metrics.aspect;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.stereotype.Component;
import pe.ms4m.kafka.etl.metrics.service.KafkaMetricsPublisherService;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Map;

@Aspect
@Component
@Slf4j
public class KafkaMetricsAspect {

    private final KafkaMetricsPublisherService publisherService;

    public KafkaMetricsAspect(KafkaMetricsPublisherService publisherService) {
        this.publisherService = publisherService;
        log.info("KafkaMetricsAspect initialized");
    }

    private record ControlSenseIdInfo(String valueC4MRowId, boolean printTextRowId) {}

    @Around("execution(* *..GenericEtlKafkaListener.onMessage(..))")
    public Object countReceived(ProceedingJoinPoint joinPoint) throws Throwable {

        Object[] args = joinPoint.getArgs();

        String topic = extractTopic(args);
        Long dltId = null;
        boolean isReprocess = false;
        String typeIdHeaderSend = null;
        Long startTime = System.currentTimeMillis();
        // Extract record
        ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];

        // Extract headers
        typeIdHeaderSend = getTypeIdHeader(record);
        isReprocess = isReprocess(record);
        dltId = isReprocess ? extractDltId(record) : null;

        if (topic != null && !isReprocess) {
            publisherService.publishReceived(topic, typeIdHeaderSend);
            log.debug("[ASPECT LIB] RECEIVED event delegated to service for topic: {}", topic);
        } else if (topic != null && isReprocess) {
            log.debug("[ASPECT LIB REPROCESS] RECEIVED event delegated to service for Headers: topic={}, isReprocess={}, dltId={}", topic, isReprocess, dltId);
        } else {
            log.debug("[ERROR ASPECT LIB REPROCESS] RECEIVED with topic NULL");
        }

        try {
            Object result = joinPoint.proceed();

            // 📊 SUCCESS
            long processingTime = System.currentTimeMillis() - startTime;
            publisherService.publishSuccess(topic, dltId, typeIdHeaderSend, processingTime);
            log.debug("[ASPECT LIB] SUCCESS event delegated to service for topic: {}", topic);

            return result;

        } catch (Exception e) {
            String errorMessage = e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
            String errorType = categorizeError(e);
            ControlSenseIdInfo info = extractControlSenseId(record);
            String valueRowC4MId = info.valueC4MRowId();
            boolean printTextCSId = info.printTextRowId();

            int attempts = extractAttemptsFromException(e); // o simplemente 3

            publisherService.publishDLT(topic, attempts, errorType, errorMessage,
                    valueRowC4MId, printTextCSId, record.value(), dltId);
            log.debug("[ASPECT LIB] DLT event delegated to service for topic: {}, errorType: {}, errorMessage: {}, valueRowC4MId: {}, printTextCSId: {}, attempts: {}",
                    topic, errorType, errorMessage, valueRowC4MId, printTextCSId, attempts);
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
        return 3; // default
    }

    private String extractTopic(Object[] args) {

        String topic = null;

        if (args.length >= 2 && args[1] instanceof String) {
            topic = (String) args[1];
        }

        return topic;
    }

    private Long extractDltId(ConsumerRecord<String, Object> record) {
        Long dltId = null;
        Header dltIdHeader = record.headers().lastHeader("dlt-id");
        if (dltIdHeader != null) {
            dltId = Long.valueOf(new String(dltIdHeader.value()));
        }
        return dltId;
    }

    private static boolean isReprocess(ConsumerRecord<String, Object> record) {
        Header isReprocessHeader = record.headers().lastHeader("is-reprocess");
        return isReprocessHeader != null && "true".equals(new String(isReprocessHeader.value()));
    }

    private String getTypeIdHeader(ConsumerRecord<String, Object> record) {
        Header typeIdHeaderReceived = record.headers().lastHeader("__TypeId__");
        return typeIdHeaderReceived != null ? new String(typeIdHeaderReceived.value()) : null;
    }

    private Exception extractError(Object[] args) {
        if (args.length >= 3 && args[2] instanceof Exception) {
            return (Exception) args[2];
        }
        return null;
    }

    private Integer extractAttempts(Object[] args) {
        if (args.length >= 4 && args[3] instanceof Integer) {
            return (Integer) args[3];
        }
        return null;
    }

    private ControlSenseIdInfo extractControlSenseId(ConsumerRecord<String, Object> consumerRecord) {

        String rowC4MId = null;
        boolean printTextCSId = false; // true: print csid text, false: print csid2 text, both identify row.

        Object value = consumerRecord.value();

        if (value instanceof Map<?,?>) {
            Map<?, ?> map = (Map<?, ?>) value;
            Object csid = map.get("controlSenseId");
            if (csid != null) {
                rowC4MId = csid.toString();
                printTextCSId = true;
            } else {
                Object csid2 = map.get("controlSenseId2");
                if (csid2 != null) {
                    rowC4MId = csid2.toString();
                    printTextCSId = false;
                }
            }
        }
        // If the value has a getter (Java object)
        else {
            try {
                Method method = value.getClass().getMethod("getControlSenseId");
                Object csid = method.invoke(value);
                if (csid != null) {
                    rowC4MId = csid.toString();
                    printTextCSId = true;
                } else {
                    method = value.getClass().getMethod("getControlSenseId2");
                    Object csid2 = method.invoke(value);
                    if (csid2 != null) {
                        rowC4MId = csid2.toString();
                        printTextCSId = false;
                    }
                }
            } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
                log.debug("No controlSenseId field in message: {}", value.getClass().getSimpleName());
            }
        }

        return new ControlSenseIdInfo(rowC4MId, printTextCSId);
    }

    private String categorizeError(Exception error) {
        String message = error.getCause() != null && error.getCause().getMessage() != null ? error.getCause().getMessage() : error.getMessage();

        if (message == null) return "UNKNOWN";

        if (message.contains("[ETL to NEWC4M]: Dependency")) {
            return "DEPENDENCY_NOT_FOUND";
        }
        if (message.contains("[ETL to NEWC4M]: Entity")) {
            return "ENTITY_NOT_FOUND";
        }
        if (message.contains("column") && message.contains("does not exist")) {
            if (message.contains("Perhaps you meant to reference the column") ) {
                return "DATABASE_ERROR_COLUMN_NAME_MISMATCH_FOUND";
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

        return error.getCause() != null ? error.getCause().getMessage() : "UNKNOWN";
    }
}