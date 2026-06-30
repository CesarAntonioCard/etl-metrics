package pe.ms4m.kafka.etl.metrics.repository;

import pe.ms4m.kafka.etl.metrics.entity.MicroserviceTopicMetricsEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Repository
public interface MicroserviceTopicMetricsRepository extends JpaRepository<MicroserviceTopicMetricsEntity, Long> {

    List<MicroserviceTopicMetricsEntity> findByMicroserviceName(String microserviceName);

    List<MicroserviceTopicMetricsEntity> findByTopicName(String topicName);

    @Modifying
    @Transactional
    @Query(value = """
    INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, received_count, last_updated, original_type_header_id)
    VALUES (:microserviceName, :topicName, 1, NOW(), :originalTypeHeaderId)
    ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
        received_count = "METRICS"."microservice_topic_metrics".received_count + 1,
        last_updated = NOW()
    """, nativeQuery = true)
    void incrementReceived(@Param("microserviceName") String microserviceName,
                           @Param("topicName") String topicName,
                           @Param("originalTypeHeaderId") String originalTypeHeaderId);

    @Modifying
    @Transactional
    @Query(value = """
        INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, success_count, last_updated, original_type_header_id)
        VALUES (:microserviceName, :topicName, 1, NOW(), :originalTypeHeaderId)
        ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
            success_count = "METRICS"."microservice_topic_metrics".success_count + 1,
            last_updated = NOW()
        """, nativeQuery = true)
    void incrementSuccess(@Param("microserviceName") String microserviceName,
                          @Param("topicName") String topicName,
                          @Param("originalTypeHeaderId") String originalTypeHeaderId);

    @Modifying
    @Transactional
    @Query(value = """
        INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, dlt_count, last_updated, original_type_header_id)
        VALUES (:microserviceName, :topicName, 1, NOW(), :originalTypeHeaderId)
        ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
            dlt_count = "METRICS"."microservice_topic_metrics".dlt_count + 1,
            last_updated = NOW()
        """, nativeQuery = true)
    void incrementDlt(@Param("microserviceName") String microserviceName,
                      @Param("topicName") String topicName,
                      @Param("originalTypeHeaderId") String originalTypeHeaderId);

    @Modifying
    @Transactional
    @Query(value = """
    INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, received_count, last_updated, original_type_header_id, last_message_timestamp)
    VALUES (:microserviceName, :topicName, :count, NOW(), :originalTypeHeaderId, :lastMessageTimestamp)
    ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
        received_count = "METRICS"."microservice_topic_metrics".received_count + :count,
        last_updated = NOW(),
        last_message_timestamp = CASE
            WHEN :lastMessageTimestamp IS NOT NULL AND ( "METRICS"."microservice_topic_metrics".last_message_timestamp IS NULL OR :lastMessageTimestamp > "METRICS"."microservice_topic_metrics".last_message_timestamp )
            THEN :lastMessageTimestamp
            ELSE "METRICS"."microservice_topic_metrics".last_message_timestamp
        END
    """, nativeQuery = true)
    void incrementReceivedBatch(@Param("microserviceName") String microserviceName,
                                @Param("topicName") String topicName,
                                @Param("count") long count,
                                @Param("originalTypeHeaderId") String originalTypeHeaderId,
                                @Param("lastMessageTimestamp") Long lastMessageTimestamp);

    @Modifying
    @Transactional
    @Query(value = """
        INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, success_count, last_updated, original_type_header_id, last_message_timestamp)
        VALUES (:microserviceName, :topicName, :count, NOW(), :originalTypeHeaderId, :lastMessageTimestamp)
        ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
            success_count = "METRICS"."microservice_topic_metrics".success_count + :count,
            last_updated = NOW(),
            last_message_timestamp = CASE
                WHEN :lastMessageTimestamp IS NOT NULL AND ( "METRICS"."microservice_topic_metrics".last_message_timestamp IS NULL OR :lastMessageTimestamp > "METRICS"."microservice_topic_metrics".last_message_timestamp )
                THEN :lastMessageTimestamp
                ELSE "METRICS"."microservice_topic_metrics".last_message_timestamp
            END
        """, nativeQuery = true)
    void incrementSuccessBatch(@Param("microserviceName") String microserviceName,
                               @Param("topicName") String topicName,
                               @Param("count") long count,
                               @Param("originalTypeHeaderId") String originalTypeHeaderId,
                               @Param("lastMessageTimestamp") Long lastMessageTimestamp);

    @Modifying
    @Transactional
    @Query(value = """
        INSERT INTO "METRICS"."microservice_topic_metrics" (microservice_name, topic_name, dlt_count, last_updated, original_type_header_id, last_message_timestamp)
        VALUES (:microserviceName, :topicName, :count, NOW(), :originalTypeHeaderId, :lastMessageTimestamp)
        ON CONFLICT (microservice_name, topic_name) DO UPDATE SET
            dlt_count = "METRICS"."microservice_topic_metrics".dlt_count + :count,
            last_updated = NOW(),
            last_message_timestamp = CASE
                WHEN :lastMessageTimestamp IS NOT NULL AND ( "METRICS"."microservice_topic_metrics".last_message_timestamp IS NULL OR :lastMessageTimestamp > "METRICS"."microservice_topic_metrics".last_message_timestamp )
                THEN :lastMessageTimestamp
                ELSE "METRICS"."microservice_topic_metrics".last_message_timestamp
            END
        """, nativeQuery = true)
    void incrementDltBatch(@Param("microserviceName") String microserviceName,
                           @Param("topicName") String topicName,
                           @Param("count") long count,
                           @Param("originalTypeHeaderId") String originalTypeHeaderId,
                           @Param("lastMessageTimestamp") Long lastMessageTimestamp);

    @Query(value = """
        SELECT * FROM "METRICS"."microservice_topic_metrics"
        WHERE (dlt_count > 0 AND :onlyDLTContain = true) OR (dlt_count = 0 AND :onlyDLTContain = false)
        """, nativeQuery = true)
    List<MicroserviceTopicMetricsEntity> finByDLTIsCero(@Param("onlyDLTContain") boolean onlyDLTContain);

    @Query(value = """
        SELECT original_type_header_id FROM "METRICS"."microservice_topic_metrics"
        WHERE topic_name = :topic limit 1
        """, nativeQuery = true)
    String findOriginalHeaderTypeByTopicName(@Param("topic") String topic);

    @Modifying
    @Transactional
    @Query(value = """
            UPDATE "METRICS"."microservice_topic_metrics" 
            SET success_reprocess_count = success_reprocess_count + :count
            WHERE topic_name = :topic
        """, nativeQuery = true)
    void incrementSuccessReprocessCount(@Param("topic") String topic, @Param("count") long count);

    boolean existsByOriginalTypeHeaderId(String originalTypeHeaderId);
}