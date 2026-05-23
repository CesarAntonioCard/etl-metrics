package pe.ms4m.kafka.etl.metrics.aspect;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import pe.ms4m.kafka.etl.metrics.service.KafkaMetricsPublisherService;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

@Aspect
@Component
@Slf4j
public class KafkaMetricsAspect {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String microserviceName;
    private final KafkaMetricsPublisherService publisherService;

    // Constructor explícito
    public KafkaMetricsAspect(
            @Qualifier("nonTransactionalKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${spring.application.name:unknown}") String microserviceName,
            KafkaMetricsPublisherService publisherService) {
        this.kafkaTemplate = kafkaTemplate;
        this.microserviceName = microserviceName;
        this.publisherService = publisherService;
    }

    private record ControlSenseIdInfo(String valueC4MRowId, boolean printTextRowId) {}

    /**
     * Intercept onMessage to count received messages
     */
    @Around("execution(* *..GenericEtlKafkaListener.onMessage(..))")
    public Object countReceived(ProceedingJoinPoint joinPoint) throws Throwable {

        Object[] args = joinPoint.getArgs();
        String topic = extractTopic(args);

        if (topic != null) {
            try {
                Map<String, Object> event = new HashMap<>();
                event.put("eventType", "received");
                event.put("microservice", microserviceName);
                event.put("topic", topic);
                event.put("timestamp", System.currentTimeMillis());

                String json = objectMapper.writeValueAsString(event);
                kafkaTemplate.send("metrics.received", topic, json);
                log.debug("[ASPECT] RECEIVED event published for topic: {}", topic);
            } catch (Exception e) {
                log.error("[ASPECT] Error publishing RECEIVED event: {}", e.getMessage());
            }
        }

        return joinPoint.proceed();
//        Object[] args = joinPoint.getArgs();
//        String topic = extractTopic(args);
//
//        if (topic != null) {
//            publisherService.publishReceived(topic);
//            log.debug("[ASPECT] RECEIVED event published for topic: {}", topic);
//        }
//
//        return joinPoint.proceed();
    }

    /**
     * Intercept recordSuccess to count success messages
     */
    @Around("execution(* *..GenericEtlKafkaListener.recordSuccess(..))")
    public Object countSuccess(ProceedingJoinPoint joinPoint) throws Throwable {
        Object[] args = joinPoint.getArgs();
        String topic = extractTopic(args);
        Long processingTimeMs = extractProcessingTimeMs(args);

        if (topic != null) {
            publisherService.publishSuccess(topic, processingTimeMs != null ? processingTimeMs : 0L);
            log.debug("[ASPECT] SUCCESS event published for topic: {}", topic);
        }

        return joinPoint.proceed();
    }

    /**
     * Intercept sendToDeadLetterTopic to count DLT messages
     */
    @Around("execution(* *..GenericEtlKafkaListener.sendToDeadLetterTopic(..))")
    public Object countDLT(ProceedingJoinPoint joinPoint) throws Throwable {
        Object[] args = joinPoint.getArgs();
        String topic = extractTopic(args);
        Exception error = extractError(args);
        Integer attempts = extractAttempts(args);
        ControlSenseIdInfo info = extractControlSenseId(args);
        String valueRowC4MId = info.valueC4MRowId();
        boolean printTextCSId = info.printTextRowId();

        if (topic != null && error != null) {
            String errorType = categorizeError(error);
            String errorMessage = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
            int retryAttempts = attempts != null ? attempts : 0;

            publisherService.publishDLT(topic, retryAttempts, errorType, errorMessage, valueRowC4MId, printTextCSId);
            log.warn("[ASPECT] DLT event published for topic: {}, errorType: {}", topic, errorType);
        }

        return joinPoint.proceed();
    }

    // Auxiliar methods to extract values from arguments
    private String extractTopic(Object[] args) {

        String topic = null;

        if (args.length >= 2 && args[1] instanceof String) {
            topic = (String) args[1];
        }

        if (args.length >= 1 && args[0] instanceof String) {
            topic = (String) args[0];
        }

        if (topic == null && args.length >= 1 && args[0] instanceof ConsumerRecord) {
            @SuppressWarnings("unchecked")
            ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
            topic = record.topic();
        }

        return topic;
    }

    private Long extractProcessingTimeMs(Object[] args) {
        // ProcessingTimeMs dont have to be passed as argument
        // Can be calculated from timestamps
        return System.currentTimeMillis();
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

    private ControlSenseIdInfo extractControlSenseId(Object[] args) {

        String rowC4MId = null;
        boolean printTextCSId = false; // true: print csid text, false: print csid2 text, both identify row.

        if (args.length >= 1 && args[0] instanceof ConsumerRecord) {
            @SuppressWarnings("unchecked")
            ConsumerRecord<String, Object> consumerRecord = (ConsumerRecord<String, Object>) args[0];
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
            // Si el value tiene getter (objeto Java)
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
        }
        return new ControlSenseIdInfo(rowC4MId, printTextCSId);
    }

    private String categorizeError(Exception error) {
        String message = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();

        if (message == null) return "UNKNOWN";

        if (message.contains("[ETL to NEWC4M]: Dependency")) {
            return "DEPENDENCY_NOT_FOUND";
        }
        if (message.contains("[ETL to NEWC4M]: Entity")) {
            return "ENTITY_NOT_FOUND";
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
//        return error.getCause() != null ? error.getCause().getClass().getSimpleName() : "UNKNOWN";
    }
}