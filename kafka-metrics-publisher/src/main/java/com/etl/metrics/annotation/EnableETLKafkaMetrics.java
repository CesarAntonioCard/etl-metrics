package com.etl.metrics.annotation;

import org.springframework.context.annotation.Import;
import com.etl.metrics.config.KafkaMetricsPublisherAutoConfiguration;

import java.lang.annotation.*;

@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import(KafkaMetricsPublisherAutoConfiguration.class)
public @interface EnableETLKafkaMetrics {
}