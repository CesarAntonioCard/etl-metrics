package pe.ms4m.kafka.etl.metrics.entity;

import jakarta.persistence.*;
import lombok.*;

@Entity
@Table(schema = "\"METRICS\"", name = "\"levels\"")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class LevelEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "name", nullable = false, unique = true, length = 100)
    private String name;
}
