package pe.ms4m.kafka.etl.metrics.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import jakarta.persistence.EntityManager;

@Component
@RequiredArgsConstructor
@Slf4j
public class DatabaseMigrationHelper {

    private final EntityManager entityManager;

    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void migrateDatabase() {
        log.info("Running database migration checks for real-time metrics...");
        try {
            // Alter microservice_topic_metrics table
            entityManager.createNativeQuery(
                    "ALTER TABLE \"METRICS\".\"microservice_topic_metrics\" ADD COLUMN IF NOT EXISTS last_message_timestamp BIGINT"
            ).executeUpdate();
            log.info("Verified column 'last_message_timestamp' in 'microservice_topic_metrics'.");

            // Alter level_runs table
            entityManager.createNativeQuery(
                    "ALTER TABLE \"METRICS\".\"level_runs\" ADD COLUMN IF NOT EXISTS real_end_time TIMESTAMP WITHOUT TIME ZONE"
            ).executeUpdate();
            entityManager.createNativeQuery(
                    "ALTER TABLE \"METRICS\".\"level_runs\" ADD COLUMN IF NOT EXISTS real_duration BIGINT"
            ).executeUpdate();
            entityManager.createNativeQuery(
                    "ALTER TABLE \"METRICS\".\"level_runs\" ADD COLUMN IF NOT EXISTS topic_filter VARCHAR(50) DEFAULT 'TODOS'"
            ).executeUpdate();
            log.info("Verified columns 'real_end_time', 'real_duration', and 'topic_filter' in 'level_runs'.");

            log.info("Database migration checks completed successfully.");
        } catch (Exception e) {
            log.error("Database migration check failed: {}", e.getMessage(), e);
        }
    }
}
