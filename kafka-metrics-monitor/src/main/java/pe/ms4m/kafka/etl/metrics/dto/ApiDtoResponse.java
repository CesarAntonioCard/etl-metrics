package pe.ms4m.kafka.etl.metrics.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ApiDtoResponse<T> {

    private boolean success;
    private String message;
    private String errorCode;
    private T data;
    private Long timestamp;

    // Factory methods to build successful responses
    public static <T> ApiDtoResponse<T> success(T data, String message) {
        return ApiDtoResponse.<T>builder()
                .success(true)
                .message(message)
                .data(data)
                .timestamp(System.currentTimeMillis())
                .build();
    }

    public static <T> ApiDtoResponse<T> success(T data) {
        return success(data, "Operation completed successfully");
    }

    // Factory methods to build error responses
    public static <T> ApiDtoResponse<T> error(String message, String errorCode) {
        return ApiDtoResponse.<T>builder()
                .success(false)
                .message(message)
                .errorCode(errorCode)
                .timestamp(System.currentTimeMillis())
                .build();
    }

    public static <T> ApiDtoResponse<T> error(String message) {
        return error(message, "UNKNOWN_ERROR");
    }
}