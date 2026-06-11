package pe.ms4m.kafka.etl.metrics.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import pe.ms4m.kafka.etl.metrics.entity.LevelEntity;

import java.util.Optional;

@Repository
public interface LevelsRepository extends JpaRepository<LevelEntity, Long> {
    Optional<LevelEntity> findByName(String name);
}
