package pe.ms4m.kafka.etl.metrics.repository;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;
import pe.ms4m.kafka.etl.metrics.entity.DltErrorEntity;

import java.util.List;

@Repository
public interface DltErrorsRepository extends JpaRepository<DltErrorEntity, Long> {

    List<DltErrorEntity> findByMicroserviceNameOrderByOccurredAtDesc(String microserviceName, Pageable pageable);

    List<DltErrorEntity> findByTopicNameOrderByOccurredAtDesc(String topicName);

    List<DltErrorEntity> findByMicroserviceNameAndTopicNameOrderByOccurredAtDesc(String microserviceName, String topicName);

    @Query("SELECT d FROM DltErrorEntity d WHERE d.microserviceName = :microserviceName ORDER BY d.occurredAt DESC")
    List<DltErrorEntity> findRecentByMicroservice(@Param("microserviceName") String microserviceName, Pageable pageable);

    @Query("SELECT d FROM DltErrorEntity d WHERE d.topicName = :topicName ORDER BY d.occurredAt DESC")
    List<DltErrorEntity> findRecentByTopic(@Param("topicName") String topicName, Pageable pageable);
}