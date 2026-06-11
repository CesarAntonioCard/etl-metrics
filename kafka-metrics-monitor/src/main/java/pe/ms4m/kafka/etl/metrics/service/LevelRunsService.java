package pe.ms4m.kafka.etl.metrics.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;
import pe.ms4m.kafka.etl.metrics.repository.LevelRunsRepository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class LevelRunsService {

    private final LevelRunsRepository levelRunsRepository;

    /**
     * Get all level runs from the database.
     */
    public List<LevelRunEntity> getAllLevelRuns() {
        return levelRunsRepository.findAll();
    }

    /**
     * Save or update a level run.
     */
    @Transactional
    public LevelRunEntity saveOrUpdateLevelRun(LevelRunEntity levelRun) {
        log.debug("Saving or updating level run: id={}, level={}, status={}", levelRun.getId(), levelRun.getLevel(), levelRun.getStatus());
        return levelRunsRepository.save(levelRun);
    }

    /**
     * Clear all level runs from the database.
     */
    @Transactional
    public void clearHistory() {
        log.warn("Clearing all level runs from database");
        levelRunsRepository.deleteAll();
    }

    /**
     * Startup sanitization: change any 'PROCESANDO' or 'PAUSADO' level runs from a previous
     * server session into 'DESCONECTADO' state, capturing its end timestamp.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void sanitizeStaleRunsOnStartup() {
        log.info("Checking for stale level runs in database on startup...");
        List<LevelRunEntity> staleRuns = levelRunsRepository.findAll().stream()
                .filter(run -> "PROCESANDO".equals(run.getStatus()) || "PAUSADO".equals(run.getStatus()))
                .collect(Collectors.toList());

        if (!staleRuns.isEmpty()) {
            LocalDateTime now = LocalDateTime.now();
            for (LevelRunEntity run : staleRuns) {
                log.info("Cleaning up stale level run: id={}, versionName='{}', status={} -> DESCONECTADO", 
                        run.getId(), run.getVersionName(), run.getStatus());
                run.setStatus("DESCONECTADO");
                run.setEndTime(now);
                run.setLastUpdated(now);
            }
            levelRunsRepository.saveAll(staleRuns);
            log.info("Successfully sanitized {} stale level runs.", staleRuns.size());
        } else {
            log.info("No stale level runs found.");
        }
    }

    /**
     * Delete a specific level run by ID.
     */
    @Transactional
    public void deleteLevelRun(Long id) {
        log.info("Deleting level run with id={}", id);
        levelRunsRepository.deleteById(id);
    }
}
