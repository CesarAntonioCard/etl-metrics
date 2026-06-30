package pe.ms4m.kafka.etl.metrics.dto.statusdlt;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DltPageResponseDTO {
    private List<DltStatusDTO> items;
    private long totalItems;
    private int totalPages;
    private int currentPage;
    private int pageSize;
    
    // Status counts for stats cards (filtered by active microservice and topic)
    private long pendingCount;
    private long successCount;
    private long failedCount;
    private long inProgressCount;
    
    // Dropdown filters lists
    private List<String> distinctMicroservices;
    private List<String> distinctTopics;
    private List<String> distinctErrorTypes;
}
