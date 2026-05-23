package pe.ms4m.kafka.etl.metrics;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class KafkaMetricsMonitorApplication {

	public static void main(String[] args) {

		SpringApplication.run(KafkaMetricsMonitorApplication.class, args);
//		SpringApplication app = new SpringApplication(KafkaMetricsMonitorApplication.class);
//		app.setLogStartupInfo(true);
//		app.run(args);
	}

}
