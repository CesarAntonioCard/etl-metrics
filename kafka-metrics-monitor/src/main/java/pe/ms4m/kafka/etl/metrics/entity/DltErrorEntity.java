package pe.ms4m.kafka.etl.metrics.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(schema = "\"METRICS\"", name = "\"dlt_errors\"", indexes = {
        @Index(name = "idx_dlt_errors_ms", columnList = "microservice_name"),
        @Index(name = "idx_dlt_errors_topic", columnList = "topic_name"),
        @Index(name = "idx_dlt_errors_occurred", columnList = "occurred_at DESC")
})
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class DltErrorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "microservice_name", nullable = false, length = 100)
    private String microserviceName;

    @Column(name = "topic_name", nullable = false, length = 255)
    private String topicName;

    @Column(name = "error_type", nullable = false, length = 200)
    private String errorType;

    @Column(name = "error_message", nullable = false, columnDefinition = "TEXT")
    private String errorMessage;

    @Column(name = "control_sense_id", length = 100)
    private String controlSenseId;

    @Column(name = "occurred_at", nullable = false)
    private LocalDateTime occurredAt;

    @Column(name = "created_at", nullable = false)
    @Builder.Default
    private LocalDateTime createdAt = LocalDateTime.now();

    @Column(name = "original_value", length = 1000)
    private String originalValue;

    @Column(name = "reprocess_count", nullable = false)
    private Integer reprocessCount;

    @Column(name = "last_reprocessed_at")
    private LocalDateTime lastReprocessedAt;

    @Column(name = "last_reprocess_result", length = 20)
    private String lastReprocessResult;

    @Column(name = "reprocessed_successfully", nullable = false)
    private Boolean reprocessedSuccessfully;

    @Column(name = "original_type_header_id", length = 100)
    private String originalTypeHeaderId;
}