package com.etl.metrics.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.EnableAspectJAutoProxy;
import org.springframework.context.annotation.Import;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import com.etl.metrics.aspect.KafkaMetricsAspect;
import com.etl.metrics.service.KafkaMetricsPublisherService;

@Configuration
@ConditionalOnProperty(name = "metrics.enabled", havingValue = "true", matchIfMissing = false)
@Import(KafkaMetricsProducerConfig.class)
@EnableAspectJAutoProxy
public class KafkaMetricsPublisherAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(KafkaMetricsPublisherAutoConfiguration.class);

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        log.info("===============================================================");
        log.info(" :: [ETL Metrics Publisher] - Library loaded correctly.");
        log.info("===============================================================");
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaMetricsPublisherService kafkaMetricsPublisherService(
            @Qualifier("metricsKafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${spring.application.name:unknown}") String appName) {
        KafkaMetricsPublisherService service = new KafkaMetricsPublisherService(kafkaTemplate);
        service.setMicroserviceName(appName);
        return service;
    }

    @Bean
    @ConditionalOnMissingBean
    public KafkaMetricsAspect kafkaMetricsAspect(KafkaMetricsPublisherService publisherService) {
        return new KafkaMetricsAspect(publisherService);
    }
}
