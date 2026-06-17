package pe.ms4m.kafka.etl.metrics.repository;

import org.springframework.data.jpa.repository.JpaSpecificationExecutor;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;

import java.util.List;
import java.util.Optional;

@Repository
public interface DltErrorsRepository extends JpaRepository<DltErrorEntity, Long>, JpaSpecificationExecutor<DltErrorEntity> {

    @Query("SELECT DISTINCT d.microserviceName FROM DltErrorEntity d WHERE d.microserviceName IS NOT NULL ORDER BY d.microserviceName")
    List<String> findDistinctMicroservices();

    @Query("SELECT DISTINCT d.topicName FROM DltErrorEntity d WHERE " +
           "(:microservice IS NULL OR :microservice = '' OR " +
           "(:microserviceMode = 'EXCLUDE' AND d.microserviceName != :microservice) OR " +
           "(:microserviceMode != 'EXCLUDE' AND d.microserviceName = :microservice)) AND " +
           "d.topicName IS NOT NULL ORDER BY d.topicName")
    List<String> findDistinctTopics(@Param("microservice") String microservice, @Param("microserviceMode") String microserviceMode);

    @Query("SELECT DISTINCT d.errorType FROM DltErrorEntity d WHERE " +
           "(:microservice IS NULL OR :microservice = '' OR " +
           "(:microserviceMode = 'EXCLUDE' AND d.microserviceName != :microservice) OR " +
           "(:microserviceMode != 'EXCLUDE' AND d.microserviceName = :microservice)) AND " +
           "(:topic IS NULL OR :topic = '' OR " +
           "(:topicMode = 'EXCLUDE' AND d.topicName != :topic) OR " +
           "(:topicMode != 'EXCLUDE' AND d.topicName = :topic)) AND " +
           "d.errorType IS NOT NULL ORDER BY d.errorType")
    List<String> findDistinctErrorTypes(
            @Param("microservice") String microservice, @Param("microserviceMode") String microserviceMode,
            @Param("topic") String topic, @Param("topicMode") String topicMode);

    List<DltErrorEntity> findByTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(String topicName);

    List<DltErrorEntity> findByMicroserviceNameAndTopicNameAndReprocessedSuccessfullyFalseOrderByOccurredAtDesc(String microserviceName, String topicName);

    @Modifying
    @Transactional
    @Query("UPDATE DltErrorEntity d SET d.reprocessedSuccessfully = :reprocessedSuccessfully, " +
            "d.lastReprocessResult = :result, " +
            "d.lastReprocessedAt = CURRENT_TIMESTAMP " +
            "WHERE d.id = :dltId")
    void updateReprocessStatus(@Param("dltId") Long dltId, @Param("result") String result, @Param("reprocessedSuccessfully") boolean reprocessedSuccessfully);

    @Modifying
    @Transactional
    @Query("UPDATE DltErrorEntity d SET d.reprocessedSuccessfully = :reprocessedSuccessfully, " +
            "d.lastReprocessResult = :result, " +
            "d.lastReprocessedAt = CURRENT_TIMESTAMP " +
            "WHERE d.id IN :dltIds")
    void updateReprocessStatusBatch(@Param("dltIds") List<Long> dltIds, @Param("result") String result, @Param("reprocessedSuccessfully") boolean reprocessedSuccessfully);

    @Modifying
    @Transactional
    @Query("UPDATE DltErrorEntity d SET d.reprocessCount = d.reprocessCount + 1 WHERE d.id = :id")
    void incrementReprocessCount(@Param("id") Long id);

    @Query("SELECT d.reprocessCount FROM DltErrorEntity d WHERE d.id = :originalDltId")
    Optional<Integer> findReprocessCountById(@Param("originalDltId") Long originalDltId);

    //Reprocess
    // Para TOPIC
    List<DltErrorEntity> findByTopicNameAndReprocessedSuccessfullyFalse(String topicName);

    // Para MICROSERVICE
    List<DltErrorEntity> findByMicroserviceNameAndReprocessedSuccessfullyFalse(String microserviceName);

    // Para ALL
    List<DltErrorEntity> findByReprocessedSuccessfullyFalse();

    // All errors regardless of success status (with occurredAt ordering)
    List<DltErrorEntity> findByTopicNameOrderByOccurredAtDesc(String topicName);
    List<DltErrorEntity> findByMicroserviceNameAndTopicNameOrderByOccurredAtDesc(String microserviceName, String topicName);
    List<DltErrorEntity> findByMicroserviceNameOrderByOccurredAtDesc(String microserviceName);
    List<DltErrorEntity> findAllByOrderByOccurredAtDesc();

    boolean existsByMicroserviceNameAndLastReprocessResultAndReprocessedSuccessfullyFalseAndLastReprocessedAtAfter(
            String microserviceName, String lastReprocessResult, java.time.LocalDateTime lastReprocessedAt);
}
