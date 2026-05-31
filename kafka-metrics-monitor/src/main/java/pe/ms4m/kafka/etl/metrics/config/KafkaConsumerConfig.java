package pe.ms4m.kafka.etl.metrics.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.Resource;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.HashMap;
import java.util.Map;

@Configuration
@RequiredArgsConstructor
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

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

    @Value("${env.kafka.is.ssl:true}")
    private boolean activateSsl;

    @Bean
    public ConsumerFactory<String, Object> consumerFactory() throws IOException {
        Map<String, Object> props = new HashMap<>();

        System.out.println("====== [DEBUG MONITOR KAFKA CONSUMER] ======");
        System.out.println("Bootstrap Servers: " + bootstrapServers);
        System.out.println("Security Protocol: " + securityProtocol);
        System.out.println("Sasl Mechanism: " + saslMechanism);
        System.out.println("Truststore Resource Info: " + sstTrustStoreLocation);
        System.out.println("Is SSL Activated (Flag): " + activateSsl);
        System.out.println("=============================================");

        // Connection
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);

        props.put(JsonDeserializer.KEY_DEFAULT_TYPE, "java.lang.String");

        // CONFIGURACIÓN CRÍTICA - IGNORAR HEADERS
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false);

        // Timeouts
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 15000);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 5000);
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 120000);

        // Retry
        props.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, 3000);
        props.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, 15000);
        props.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, 1000);

        // Fetch
        props.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        props.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);

        // Offset
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Límites
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 25);
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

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
                    System.out.println("[WARN MONITOR CONSUMER] El archivo de truststore no existe en el sistema. Saltando propiedades SSL.");
                }
            } catch (Exception e) {
                System.err.println("[WARN MONITOR CONSUMER] No se pudo configurar el SSL Truststore: " + e.getMessage());
            }
        }

        return new DefaultKafkaConsumerFactory<>(props);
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
            String suffix = (sstTrustStoreType != null && sstTrustStoreType.toLowerCase().contains("pkcs")) ? ".p12" : ".jks";
            File tempFile = File.createTempFile("kafka-truststore", suffix);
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

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() throws IOException {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory());
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setPollTimeout(1000);
        return factory;
    }
}