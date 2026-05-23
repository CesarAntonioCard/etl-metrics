package pe.ms4m.kafka.etl.metrics.annotation;

import org.springframework.context.annotation.Import;
import pe.ms4m.kafka.etl.metrics.config.KafkaMetricsPublisherAutoConfiguration;

import java.lang.annotation.*;

@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import(KafkaMetricsPublisherAutoConfiguration.class)
public @interface EnableETLKafkaMetrics {
}