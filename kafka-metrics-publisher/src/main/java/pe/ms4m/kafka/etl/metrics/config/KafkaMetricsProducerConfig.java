package pe.ms4m.kafka.etl.metrics.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaMetricsProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.security.protocol:#{null}}")
    private String securityProtocol;

    @Value("${spring.kafka.properties.sasl.mechanism:#{null}}")
    private String saslMechanism;

    @Value("${spring.kafka.properties.sasl.jaas.config:#{null}}")
    private String saslJaasConfig;

    @Value("${spring.kafka.ssl.trust-store-type:#{null}}")
    private String sstTrustStoreType;

    @Value("${spring.kafka.ssl.trust-store-password:#{null}}")
    private String sstTrustStorePassword;

    @Value("${spring.kafka.ssl.trust-store-location:#{null}}")
    private String sstTrustStoreLocationPath;

    private Map<String, Object> getBaseConfigs() throws IOException {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        this.applySecurityAndRetryProps(props);
        return props;
    }

    // This template is used for sending metrics data, which is expected to be in JSON format.
    @Bean("metricsKafkaTemplate")
    public KafkaTemplate<String, Object> metricsKafkaTemplate() throws IOException {
        Map<String, Object> props = getBaseConfigs();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    private void applySecurityAndRetryProps(Map<String, Object> props) throws IOException {
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 5000);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 15000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);

        if (securityProtocol != null && !securityProtocol.isEmpty()) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
            props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
            props.put(SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);
        }

        if (sstTrustStoreLocationPath != null && sstTrustStoreType != null) {
            props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, sstTrustStoreType);
            props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, sstTrustStorePassword);

            org.springframework.core.io.Resource resource = new org.springframework.core.io.DefaultResourceLoader().getResource(sstTrustStoreLocationPath);
            String trustStorePath = resolveTrustStorePath(resource);
            props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStorePath);
        }
    }

    private String resolveTrustStorePath(org.springframework.core.io.Resource resource) throws IOException {
        try {
            return resource.getFile().getAbsolutePath();
        } catch (IOException e) {
            File tempFile = File.createTempFile("kafka-producer-truststore", ".jks");
            tempFile.deleteOnExit();
            try (InputStream is = resource.getInputStream(); FileOutputStream os = new FileOutputStream(tempFile)) {
                byte[] buffer = new byte[1024];
                int bytesRead;
                while ((bytesRead = is.read(buffer)) != -1) {
                    os.write(buffer, 0, bytesRead);
                }
            }
            return tempFile.getAbsolutePath();
        }
    }
}