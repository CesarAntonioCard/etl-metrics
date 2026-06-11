package pe.ms4m.kafka.etl.metrics.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;
import pe.ms4m.kafka.etl.metrics.dto.*;
import pe.ms4m.kafka.etl.metrics.dto.statusdlt.DltStatusDTO;

import jakarta.annotation.PreDestroy;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;

@Service
@Slf4j
public class SseService {

    private final List<SseEmitterWrapper> emitters = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, Set<Object>> pendingEvents = new ConcurrentHashMap<>();
    private final MetricsQueryService metricsQueryService;
    private final ObjectMapper objectMapper;

    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "sse-scheduler");
        thread.setDaemon(true);
        return thread;
    });

    private final ExecutorService broadcastExecutor = Executors.newCachedThreadPool(runnable -> {
        Thread thread = new Thread(runnable, "sse-broadcast");
        thread.setDaemon(true);
        return thread;
    });

    public SseService(MetricsQueryService metricsQueryService, ObjectMapper objectMapper) {
        this.metricsQueryService = metricsQueryService;
        this.objectMapper = objectMapper;
        // Send a heartbeat event every 25 seconds to keep the connection alive
        scheduler.scheduleAtFixedRate(this::sendHeartbeat, 25, 25, TimeUnit.SECONDS);
        // Flush pending batched events every 500 milliseconds
        scheduler.scheduleAtFixedRate(this::flushEvents, 500, 500, TimeUnit.MILLISECONDS);
    }

    public SseEmitter subscribe() {
        // Timeout of 30 minutes (1800000 milliseconds)
        SseEmitter emitter = new SseEmitter(1800000L);
        SseEmitterWrapper wrapper = new SseEmitterWrapper(emitter);
        this.emitters.add(wrapper);

        emitter.onCompletion(() -> {
            log.debug("SSE emitter completed, removing client");
            this.emitters.remove(wrapper);
        });

        emitter.onTimeout(() -> {
            log.debug("SSE emitter timed out, removing client");
            this.emitters.remove(wrapper);
        });

        emitter.onError((ex) -> {
            log.debug("SSE emitter error/disconnect: {}, removing client", ex.getMessage());
            this.emitters.remove(wrapper);
        });

        // Send initialization message to establish the SSE stream
        try {
            wrapper.send(SseEmitter.event()
                    .name("connect")
                    .data("Connection established. Subscribed to ETL metrics events."));
            log.info("New SSE client subscribed. Total emitters: {}", emitters.size());
        } catch (IOException e) {
            log.error("Failed to send connection init event, removing emitter", e);
            this.emitters.remove(wrapper);
        }

        return emitter;
    }

    public void broadcast(String eventName, Object data) {
        if (emitters.isEmpty()) {
            return;
        }
        // Buffer event data to be flushed in the next batch under lock
        Set<Object> dataset = pendingEvents.computeIfAbsent(eventName, k -> ConcurrentHashMap.newKeySet());
        synchronized (dataset) {
            dataset.add(data);
        }
    }

    private void flushEvents() {
        try {
            if (pendingEvents.isEmpty() || emitters.isEmpty()) {
                return;
            }

            // Copy and clear current pending events under Lock
            List<String> eventsToFlush = new ArrayList<>();
            for (Map.Entry<String, Set<Object>> entry : pendingEvents.entrySet()) {
                Set<Object> dataset = entry.getValue();
                if (dataset != null && !dataset.isEmpty()) {
                    synchronized (dataset) {
                        dataset.clear();
                    }
                    eventsToFlush.add(entry.getKey());
                }
            }

            if (eventsToFlush.isEmpty()) {
                return;
            }

            // Fetch DTOs once based on the event types present
            boolean hasReceived = eventsToFlush.contains("received");
            boolean hasSuccess = eventsToFlush.contains("success");
            boolean hasDlt = eventsToFlush.contains("dlt");
            boolean hasReprocess = eventsToFlush.contains("reprocess");
            boolean hasReset = eventsToFlush.contains("reset");

            final GlobalMetricsDTO globalMetrics = metricsQueryService.getGlobalMetrics();
            final ResponseTopicsDTO topics = metricsQueryService.getAllTopics();
            final List<DltStatusDTO> dltList = (hasDlt || hasReprocess || hasReset) 
                    ? metricsQueryService.getDltErrors(null, null) 
                    : null;

            // Broadcast the batches to all emitters asynchronously
            broadcastExecutor.submit(() -> {
                List<SseEmitterWrapper> deadEmitters = new ArrayList<>();
                for (SseEmitterWrapper wrapper : emitters) {
                    try {
                        for (String eventName : eventsToFlush) {
                            Map<String, Object> payload = new HashMap<>();
                            payload.put("global", globalMetrics);
                            payload.put("topics", topics);
                            if ("dlt".equals(eventName) || "reprocess".equals(eventName) || "reset".equals(eventName)) {
                                payload.put("dlt", dltList);
                            }
                            
                            // Manually serialize to JSON string to ensure JSR-310 dates are formatted correctly
                            // and the client receives a reliable JSON payload.
                            String jsonPayload = objectMapper.writeValueAsString(payload);
                            
                            wrapper.send(SseEmitter.event()
                                    .name(eventName)
                                    .data(jsonPayload));
                        }
                    } catch (Exception e) {
                        log.debug("Error broadcasting batch to emitter, marking as dead", e);
                        deadEmitters.add(wrapper);
                    }
                }

                if (!deadEmitters.isEmpty()) {
                    this.emitters.removeAll(deadEmitters);
                    log.debug("Removed {} dead SSE emitters. Remaining: {}", deadEmitters.size(), emitters.size());
                }
            });
        } catch (Exception e) {
            log.error("Exception in SSE flushEvents: {}", e.getMessage(), e);
        }
    }

    private void sendHeartbeat() {
        // Broadcast heartbeat directly bypasses the batching
        broadcastExecutor.submit(() -> {
            List<SseEmitterWrapper> deadEmitters = new ArrayList<>();
            for (SseEmitterWrapper wrapper : emitters) {
                try {
                    wrapper.send(SseEmitter.event()
                            .name("heartbeat")
                            .data("keep-alive"));
                } catch (Exception e) {
                    log.debug("Error sending heartbeat to emitter, marking as dead", e);
                    deadEmitters.add(wrapper);
                }
            }
            if (!deadEmitters.isEmpty()) {
                this.emitters.removeAll(deadEmitters);
            }
        });
    }

    @PreDestroy
    public void shutdown() {
        log.info("Shutting down SSE scheduler and broadcast executor...");
        scheduler.shutdown();
        broadcastExecutor.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
            if (!broadcastExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                broadcastExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            broadcastExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
         * Thread-safe wrapper for SseEmitter to isolate synchronization monitor locking.
     * */
    private record SseEmitterWrapper(SseEmitter emitter) {

        public synchronized void send(SseEmitter.SseEventBuilder builder) throws IOException {
            this.emitter.send(builder);
        }
    }
}
