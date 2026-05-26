//package pe.ms4m.kafka.etl.metrics.aspect;
//
//import lombok.extern.slf4j.Slf4j;
//import org.apache.kafka.clients.consumer.ConsumerRecord;
//import org.apache.kafka.common.header.Header;
//import org.aspectj.lang.ProceedingJoinPoint;
//import org.aspectj.lang.annotation.Around;
//import org.aspectj.lang.annotation.Aspect;
//import org.springframework.stereotype.Component;
//import pe.ms4m.kafka.etl.metrics.service.KafkaMetricsPublisherService;
//
//import java.lang.reflect.InvocationTargetException;
//import java.lang.reflect.Method;
//import java.util.Map;
//
//@Aspect
//@Component
//@Slf4j
//public class KafkaMetricsAspectBefore {
//
//    private final KafkaMetricsPublisherService publisherService;
//
//    public KafkaMetricsAspect(KafkaMetricsPublisherService publisherService) {
//        this.publisherService = publisherService;
//        log.info("KafkaMetricsAspect initialized");
//    }
//
//    private record ControlSenseIdInfo(String valueC4MRowId, boolean printTextRowId) {}
//
//    @Around("execution(* *..GenericEtlKafkaListener.onMessage(..))")
//    public Object countReceived(ProceedingJoinPoint joinPoint) throws Throwable {
//
//        Object[] args = joinPoint.getArgs();
//
//        String topic = extractTopic(args);
//        Long dltId = null;
//        boolean isReprocess = false;
//        String typeIdHeaderSend = null;
//
//        // Extract record
//        ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
//
//        // Extract headers
//        typeIdHeaderSend = getTypeIdHeader(record);
//        isReprocess = isReprocess(record);
//        dltId = isReprocess ? extractDltId(record) : null;
//
//        if (topic != null && !isReprocess) {
//            publisherService.publishReceived(topic, typeIdHeaderSend);
//            log.debug("[ASPECT LIB] RECEIVED event delegated to service for topic: {}", topic);
//        } else if (topic != null && isReprocess) {
//            log.debug("[ASPECT LIB REPROCESS] RECEIVED event delegated to service for Headers: topic={}, isReprocess={}, dltId={}", topic, isReprocess, dltId);
//        } else {
//            log.debug("[ERROR ASPECT LIB REPROCESS] RECEIVED with topic NULL");
//        }
//
//        return joinPoint.proceed();
//    }
//
//    /**
//     * Intercept recordSuccess to count success messages
//     */
//    @Around("execution(* *..GenericEtlKafkaListener.recordSuccess(..))")
//    public Object countSuccess(ProceedingJoinPoint joinPoint) throws Throwable {
//        Object[] args = joinPoint.getArgs();
//        String topic = extractTopic(args);
//        Long dltId = null;
//        boolean isReprocess = false;
//        String typeIdHeaderSend = null;
//        Long processingTimeMs = extractProcessingTimeMs(args);
//
//        // Extract record
//        ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
//
//        // Extract headers
//        typeIdHeaderSend = getTypeIdHeader(record);
//        isReprocess = isReprocess(record);
//        dltId = isReprocess ? extractDltId(record) : null;
//
//        if (topic != null) {
//            publisherService.publishSuccess(topic, dltId, typeIdHeaderSend, processingTimeMs != null ? processingTimeMs : 0L);
//            log.debug("[ASPECT LIB] SUCCESS event delegated to service for topic: {}", topic);
//        }
//
//        return joinPoint.proceed();
//    }
//
//    /**
//     * Intercept sendToDeadLetterTopic to count DLT messages
//     */
//    @Around("execution(* *..GenericEtlKafkaListener.sendToDeadLetterTopic(..))")
//    public Object countDLT(ProceedingJoinPoint joinPoint) throws Throwable {
//        Object[] args = joinPoint.getArgs();
//        String topic = extractTopic(args);
//        Exception error = extractError(args);
//        Integer attempts = extractAttempts(args);
//        ControlSenseIdInfo info = extractControlSenseId(args);
//        String valueRowC4MId = info.valueC4MRowId();
//        boolean printTextCSId = info.printTextRowId();
//        Long dltId = null;
//
//        // Extract record
//        ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
//
//        // Extract original value
//        Object originalValue = record.value();
//
//        // Extract dltId headers
//        Header dltIdHeader = record.headers().lastHeader("dlt-id");
//        if (dltIdHeader != null) {
//            dltId = Long.valueOf(new String(dltIdHeader.value()));
//        }
//
//        if (topic != null && error != null) {
//            String errorType = categorizeError(error);
//            String errorMessage = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
//            int retryAttempts = attempts != null ? attempts : 0;
//
//            publisherService.publishDLT(topic, retryAttempts, errorType, errorMessage, valueRowC4MId, printTextCSId, originalValue, dltId);
//            log.warn("[ASPECT LIB] DLT event published for topic: {}, errorType: {}", topic, errorType);
//        }
//
//        return joinPoint.proceed();
//    }
//
//    // Auxiliar methods to extract values from arguments
//    private String extractTopic(Object[] args) {
//
//        String topic = null;
//
//        if (args.length >= 2 && args[1] instanceof String) {
//            topic = (String) args[1];
//        }
//
////        if (args.length >= 1 && args[0] instanceof String) {
////            topic = (String) args[0];
////        }
//
////        if (topic == null && args.length >= 1 && args[0] instanceof ConsumerRecord) {
////            @SuppressWarnings("unchecked")
////            ConsumerRecord<String, Object> record = (ConsumerRecord<String, Object>) args[0];
////            topic = record.topic();
////        }
//
//        return topic;
//    }
//
//    private Long extractDltId(ConsumerRecord<String, Object> record) {
//        Long dltId = null;
//        Header dltIdHeader = record.headers().lastHeader("dlt-id");
//        if (dltIdHeader != null) {
//            dltId = Long.valueOf(new String(dltIdHeader.value()));
//        }
//        return dltId;
//    }
//
//    private static boolean isReprocess(ConsumerRecord<String, Object> record) {
//        Header isReprocessHeader = record.headers().lastHeader("is-reprocess");
//        return isReprocessHeader != null && "true".equals(new String(isReprocessHeader.value()));
//    }
//
//    private String getTypeIdHeader(ConsumerRecord<String, Object> record) {
//        Header typeIdHeaderReceived = record.headers().lastHeader("__TypeId__");
//        return typeIdHeaderReceived != null ? new String(typeIdHeaderReceived.value()) : null;
//    }
//
//    private Long extractProcessingTimeMs(Object[] args) {
//        // ProcessingTimeMs don't have to be passed as argument
//        // Can be calculated from timestamps
//        return System.currentTimeMillis();
//    }
//
//    private Exception extractError(Object[] args) {
//        if (args.length >= 3 && args[2] instanceof Exception) {
//            return (Exception) args[2];
//        }
//        return null;
//    }
//
//    private Integer extractAttempts(Object[] args) {
//        if (args.length >= 4 && args[3] instanceof Integer) {
//            return (Integer) args[3];
//        }
//        return null;
//    }
//
//    private ControlSenseIdInfo extractControlSenseId(Object[] args) {
//
//        String rowC4MId = null;
//        boolean printTextCSId = false; // true: print csid text, false: print csid2 text, both identify row.
//
//        if (args.length >= 1 && args[0] instanceof ConsumerRecord) {
//            @SuppressWarnings("unchecked")
//            ConsumerRecord<String, Object> consumerRecord = (ConsumerRecord<String, Object>) args[0];
//            Object value = consumerRecord.value();
//
//            if (value instanceof Map<?,?>) {
//                Map<?, ?> map = (Map<?, ?>) value;
//                Object csid = map.get("controlSenseId");
//                if (csid != null) {
//                    rowC4MId = csid.toString();
//                    printTextCSId = true;
//                } else {
//                    Object csid2 = map.get("controlSenseId2");
//                    if (csid2 != null) {
//                        rowC4MId = csid2.toString();
//                        printTextCSId = false;
//                    }
//                }
//            }
//            // If the value has a getter (Java object)
//            else {
//                try {
//                    Method method = value.getClass().getMethod("getControlSenseId");
//                    Object csid = method.invoke(value);
//                    if (csid != null) {
//                        rowC4MId = csid.toString();
//                        printTextCSId = true;
//                    } else {
//                        method = value.getClass().getMethod("getControlSenseId2");
//                        Object csid2 = method.invoke(value);
//                        if (csid2 != null) {
//                            rowC4MId = csid2.toString();
//                            printTextCSId = false;
//                        }
//                    }
//                } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
//                    log.debug("No controlSenseId field in message: {}", value.getClass().getSimpleName());
//                }
//            }
//        }
//        return new ControlSenseIdInfo(rowC4MId, printTextCSId);
//    }
//
//    private String categorizeError(Exception error) {
//        String message = error.getCause() != null ? error.getCause().getMessage() : error.getMessage();
//
//        if (message == null) return "UNKNOWN";
//
//        if (message.contains("[ETL to NEWC4M]: Dependency")) {
//            return "DEPENDENCY_NOT_FOUND";
//        }
//        if (message.contains("[ETL to NEWC4M]: Entity")) {
//            return "ENTITY_NOT_FOUND";
//        }
//        if (message.contains("Timeout") || message.contains("timeout")) {
//            return "TIMEOUT";
//        }
//        if (message.contains("Validation") || message.contains("validation")) {
//            return "VALIDATION_ERROR";
//        }
//        if (message.contains("Connection") || message.contains("connection")) {
//            return "CONNECTION_ERROR";
//        }
//
//        return error.getCause() != null ? error.getCause().getMessage() : "UNKNOWN";
////        return error.getCause() != null ? error.getCause().getClass().getSimpleName() : "UNKNOWN";
//    }
//}