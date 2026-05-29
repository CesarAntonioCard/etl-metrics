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
import org.springframework.core.io.Resource;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaProducerConfig {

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
    private Resource sstTrustStoreLocation;

    @Value("${env.kafka.is.ssl:false}")
    private boolean activateSsl;

    private Map<String, Object> getBaseConfigs() throws IOException {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        this.applySecurityAndRetryProps(props);
        return props;
    }

    @Bean("byteArrayKafkaTemplate")
    public KafkaTemplate<String, byte[]> byteArrayKafkaTemplate() throws IOException {
        Map<String, Object> props = getBaseConfigs();
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(props));
    }

    private void applySecurityAndRetryProps(Map<String, Object> props) throws IOException {
        // Connection retries
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 5000);

        // Timeouts of connection
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 15000);
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 30000);

        // Validate if security protocol is not empty
        if (securityProtocol != null && !securityProtocol.isEmpty()) {
            props.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, securityProtocol);
            props.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
            props.put(SaslConfigs.SASL_JAAS_CONFIG, saslJaasConfig);
        }

        if (activateSsl && sstTrustStoreLocation != null && sstTrustStoreType != null) {
            try {
                if (sstTrustStoreLocation.exists()) {
                    props.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, sstTrustStoreType);
                    props.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, sstTrustStorePassword);

                    String trustStorePath = resolveTrustStorePath(sstTrustStoreLocation);
                    props.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, trustStorePath);
                } else {
                    // Log preventivo en lugar de colapsar la app si la ruta por defecto está rota en QA
                    System.out.println("[WARN LIBRERÍA METRICAS] El archivo de truststore especificado no existe. Omitiendo propiedades SSL.");
                }
            } catch (Exception e) {
                System.err.println("[WARN LIBRERÍA METRICAS] Error al procesar el almacén de certificados: " + e.getMessage());
            }
        }
    }

    /**
     * Extracts the trust store path from a Spring resource.
     * If the resource is a file on the filesystem, returns its absolute path.
     * If the resource is not a file, creates a temporary file and copies its contents to it.
     * @param resource The Spring resource to extract the trust store path from.
     * @return The trust store path as a String.
     */
    private String resolveTrustStorePath(Resource resource) throws IOException {
        try {
            return resource.getFile().getAbsolutePath();
        } catch (IOException e) {
            // Se adapta dinámicamente si el truststore usa la extensión de la configuración (.p12 o .jks)
            String suffix = (sstTrustStoreType != null && sstTrustStoreType.toLowerCase().contains("pkcs")) ? ".p12" : ".jks";
            File tempFile = File.createTempFile("kafka-producer-truststore", suffix);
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