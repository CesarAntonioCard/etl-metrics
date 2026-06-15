package pe.ms4m.kafka.etl.metrics.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(schema = "\"METRICS\"", name = "\"level_runs\"")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class LevelRunEntity {

    @Id
    @Column(name = "id")
    private Long id;

    @Column(name = "level_name", nullable = false, length = 100)
    private String level;

    @Column(name = "version_name", nullable = false, length = 150)
    private String versionName;

    @Column(name = "start_time", nullable = false)
    private LocalDateTime startTime;

    @Column(name = "end_time")
    private LocalDateTime endTime;

    @Column(name = "duration", nullable = false)
    private Long duration;

    @Column(name = "status", nullable = false, length = 50)
    private String status;

    @Column(name = "last_updated", nullable = false)
    private LocalDateTime lastUpdated;

    @Column(name = "total_received", nullable = false)
    @Builder.Default
    private Long totalReceived = 0L;

    @Column(name = "total_success", nullable = false)
    @Builder.Default
    private Long totalSuccess = 0L;

    @Column(name = "total_dlt", nullable = false)
    @Builder.Default
    private Long totalDlt = 0L;

    @Column(name = "real_end_time")
    private LocalDateTime realEndTime;

    @Column(name = "real_duration")
    private Long realDuration;

    @Column(name = "topic_filter", length = 50)
    @Builder.Default
    private String topicFilter = "TODOS";
}
