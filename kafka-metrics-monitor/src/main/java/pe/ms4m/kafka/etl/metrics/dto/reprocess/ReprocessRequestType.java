package pe.ms4m.kafka.etl.metrics.dto.reprocess;

import lombok.Data;
import java.util.List;

@Data
public class ReprocessRequestType {
    private String type; // IDS, TOPIC, MICROSERVICE, ALL
    private String name; // TOPIC, MICROSERVICE
    private List<Long> ids;
}