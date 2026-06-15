package pe.ms4m.kafka.etl.metrics.entity;

import jakarta.persistence.*;
import lombok.*;
import java.time.LocalDateTime;

@Entity
@Table(schema = "\"METRICS\"", name = "\"microservice_topic_metrics\"",
        uniqueConstraints = @UniqueConstraint(columnNames = {"microservice_name", "topic_name"}))
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MicroserviceTopicMetricsEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "microservice_name", nullable = false, length = 100)
    private String microserviceName;

    @Column(name = "topic_name", nullable = false, length = 255)
    private String topicName;

    @Column(name = "received_count", nullable = false)
    @Builder.Default
    private Long receivedCount = 0L;

    @Column(name = "success_count", nullable = false)
    @Builder.Default
    private Long successCount = 0L;

    @Column(name = "dlt_count", nullable = false)
    @Builder.Default
    private Long dltCount = 0L;

    @Column(name = "success_reprocess_count", nullable = false)
    @Builder.Default
    private Long successReprocessCount = 0L;

    @Column(name = "last_updated", nullable = false)
    @Builder.Default
    private LocalDateTime lastUpdated = LocalDateTime.now();

    @Column(name = "original_type_header_id", length = 100)
    private String originalTypeHeaderId;

    @Column(name = "last_message_timestamp")
    private Long lastMessageTimestamp;
}