package pe.ms4m.kafka.etl.metrics.config;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.kafka.core.KafkaTemplate;
import pe.ms4m.kafka.etl.metrics.aspect.KafkaMetricsAspect;
import pe.ms4m.kafka.etl.metrics.service.KafkaMetricsPublisherService;

@Configuration
@ConditionalOnProperty(name = "metrics.enabled", havingValue = "true", matchIfMissing = false)
@EnableAspectJAutoProxy
public class KafkaMetricsPublisherAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public KafkaMetricsPublisherService kafkaMetricsPublisherService(
            @Qualifier("nonTransactionalKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate) {
        return new KafkaMetricsPublisherService(kafkaTemplate);
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaMetricsAspect kafkaMetricsAspect(KafkaMetricsPublisherService publisherService) {
        return new KafkaMetricsAspect(publisherService);
    }
}