package com.etl.metrics.repository;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;
import com.etl.metrics.entity.LevelEntity;

import java.util.Optional;

@Repository
public interface LevelsRepository extends JpaRepository<LevelEntity, Long> {
    Optional<LevelEntity> findByName(String name);
}
