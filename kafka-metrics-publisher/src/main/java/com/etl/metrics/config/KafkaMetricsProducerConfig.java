package com.etl.metrics.config;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.Resource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import lombok.extern.slf4j.Slf4j;

@Configuration
@Slf4j
public class KafkaMetricsProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private List<String> bootstrapServers;

    @Value("${spring.kafka.properties.security.protocol:#{null}}")
    private String securityProtocol;

    @Value("${spring.kafka.properties.sasl.mechanism:#{null}}")
    private String saslMechanism;

    @Value("${spring.kafka.properties.sasl.jaas.config:#{null}}")
    private String saslJaasConfig;

    @Value("${spring.kafka.ssl.trust-store-type:#{null}}")
    private String sslTrustStoreType;

    @Value("${spring.kafka.ssl.trust-store-password:#{null}}")
    private String sslTrustStorePassword;

    @Value("${spring.kafka.ssl.trust-store-location:#{null}}")
    private Resource sslTrustStoreLocation;

    @Value("${env.kafka.is.ssl:false}")
    private boolean activateSsl;

    @Bean(name = "metricsProducerConfigs")
    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // Configuración óptima para el productor de métricas (No transaccional)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 5000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 15000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);

        // 1. Inyección de Seguridad SASL
        if (securityProtocol != null && !securityProtocol.isEmpty() && !"PLAINTEXT".equalsIgnoreCase(securityProtocol)) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
            props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
            props.put(SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);
        }

        // 2. Control de SSL
        if (activateSsl && sslTrustStoreLocation != null && sslTrustStoreType != null) {
            try {
                if (sslTrustStoreLocation.exists()) {
                    props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, sslTrustStoreType);
                    props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, sslTrustStorePassword);
                    props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, sslTrustStoreLocation.getFile().getAbsolutePath());
                }
            } catch (IOException e) {
                // Logging to advertise the issue but allowing the application to start without SSL if the truststore cannot be loaded
                log.warn("[WARN LIBRERÍA METRICAS] No se pudo mapear el archivo físico del truststore: " + e.getMessage());
            }
        }

        return props;
    }

    @Bean(name = "metricsProducerFactory")
    public ProducerFactory<String, Object> metricsProducerFactory() {
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean(name = "metricsKafkaTemplate")
    public KafkaTemplate<String, Object> metricsKafkaTemplate() {
        return new KafkaTemplate<>(metricsProducerFactory());
    }
}
