package pe.ms4m.kafka.etl.metrics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@EnableKafka
@SpringBootApplication
public class KafkaMetricsMonitorApplication {

	public static void main(String[] args) {
		SpringApplication.run(KafkaMetricsMonitorApplication.class, args);
	}

}
