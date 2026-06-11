package pe.ms4m.kafka.etl.metrics.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import pe.ms4m.kafka.etl.metrics.entity.LevelEntity;
import pe.ms4m.kafka.etl.metrics.entity.LevelRunEntity;
import pe.ms4m.kafka.etl.metrics.repository.LevelsRepository;
import pe.ms4m.kafka.etl.metrics.repository.LevelRunsRepository;

import java.util.List;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class LevelService {

    private final LevelsRepository levelsRepository;
    private final LevelRunsRepository levelRunsRepository;

    /**
     * Get all levels from the database.
     */
    public List<LevelEntity> getAllLevels() {
        return levelsRepository.findAll();
    }

    /**
     * Add a new level to the database.
     */
    @Transactional
    public LevelEntity addLevel(String name) {
        if (levelsRepository.findByName(name).isPresent()) {
            throw new IllegalArgumentException("El nivel '" + name + "' ya existe.");
        }
        LevelEntity level = LevelEntity.builder().name(name).build();
        log.info("Adding new level to database: {}", name);
        return levelsRepository.save(level);
    }

    /**
     * Edit a level name and update all uses of it in level runs history in cascade.
     */
    @Transactional
    public LevelEntity editLevel(Long id, String newName) {
        LevelEntity level = levelsRepository.findById(id)
                .orElseThrow(() -> new IllegalArgumentException("Nivel no encontrado."));

        if (!level.getName().equals(newName) && levelsRepository.findByName(newName).isPresent()) {
            throw new IllegalArgumentException("Ya existe otro nivel con el nombre '" + newName + "'.");
        }

        String oldName = level.getName();
        level.setName(newName);
        LevelEntity savedLevel = levelsRepository.save(level);

        // Update level name and versionName in level_runs table
        log.info("Renaming level from '{}' to '{}' in level runs history...", oldName, newName);
        List<LevelRunEntity> runsToUpdate = levelRunsRepository.findAll().stream()
                .filter(run -> oldName.equals(run.getLevel()))
                .collect(Collectors.toList());

        for (LevelRunEntity run : runsToUpdate) {
            run.setLevel(newName);
            if (run.getVersionName().contains(oldName)) {
                run.setVersionName(run.getVersionName().replace(oldName, newName));
            }
        }
        levelRunsRepository.saveAll(runsToUpdate);
        log.info("Cascade updated {} level runs.", runsToUpdate.size());

        return savedLevel;
    }

    /**
     * Pre-populate default levels 1 to 8 if levels table is empty.
     */
    @EventListener(ApplicationReadyEvent.class)
    @Transactional
    public void populateDefaultLevels() {
        if (levelsRepository.count() == 0) {
            log.info("Levels table is empty. Pre-populating default levels 1 to 8...");
            for (int i = 1; i <= 8; i++) {
                levelsRepository.save(LevelEntity.builder().name("Nivel " + i).build());
            }
            log.info("Pre-populated default levels.");
        }
    }
}
