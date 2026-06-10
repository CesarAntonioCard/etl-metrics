package pe.ms4m.kafka.etl.metrics.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;

@Repository
public interface LevelRunsRepository extends JpaRepository<LevelRunEntity, Long> {
}
