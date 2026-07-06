# ETL Metrics

> A Spring Boot framework for tracking Kafka consumer metrics with **real-time dashboards** and **DLT reprocessing**.

![Java 21](https://img.shields.io/badge/Java-21-%23ED8B00?logo=openjdk)
![Spring Boot 3.5](https://img.shields.io/badge/Spring%20Boot-3.5-%236DB33F?logo=springboot)
![Kafka](https://img.shields.io/badge/Kafka-7.7-%23231F20?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-%234169E1?logo=postgresql)
![License](https://img.shields.io/badge/License-MIT-green)

---

## Screenshots

### Global Dashboard
![Global Dashboard](img/General.png)

### Topic Metrics
![Topic Metrics](img/Topics.png)

### DLT Error Management
![DLT Errors](img/DLT%20Errors.png)

---

## Architecture

```
┌─────────────────────────┐     ┌──────────────────────────────┐
│  Your Microservice      │     │  kafka-metrics-publisher     │
│  (Spring Boot + Kafka)  │────▶│  (Spring Boot Starter)       │
│                         │     │                              │
│  @KafkaListener         │     │  Publishes to Kafka topics:  │
│   onMessage()           │     │  - metrics.received          │
│                         │     │  - metrics.success           │
│                         │     │  - metrics.dlt               │
└─────────────────────────┘     └──────────┬───────────────────┘
                                           │
                                           ▼
                               ┌──────────────────────────┐
                               │  kafka-metrics-monitor    │
                               │  (Web Dashboard)         │
                               │                          │
                               │  Consumes metrics topics  │
                               │  Stores in PostgreSQL    │
                               │  SSE real-time updates   │
                               │  DLT reprocess API       │
                               └──────────────────────────┘
```

---

## Modules

### 1. `kafka-metrics-publisher` (Spring Boot Starter)

Automatically publishes consumer metrics to Kafka topics via AOP. Drop it into any Spring Boot project that consumes Kafka messages.

**Add to your project:**

```xml
<dependency>
    <groupId>com.etl.metrics</groupId>
    <artifactId>kafka-metrics-publisher</artifactId>
    <version>1.0.0</version>
</dependency>
```

**Enable it:**

```java
@EnableETLKafkaMetrics
@SpringBootApplication
public class MyApplication { ... }
```

Or in `application.yml`:

```yaml
metrics:
  enabled: true
```

**How it works:**

1. The AOP aspect intercepts methods annotated with `@KafkaListener`
2. **Before** processing: publishes a `received` event to `metrics.received`
3. **After** successful processing: publishes a `success` event to `metrics.success`
4. **On exception**: publishes a `dlt` event to `metrics.dlt` with error details

**Configuration properties:**

| Property | Default | Description |
|---|---|---|
| `metrics.enabled` | `false` | Enable the metrics publisher |
| `metrics.topic.received` | `metrics.received` | Kafka topic for received events |
| `metrics.topic.success` | `metrics.success` | Kafka topic for success events |
| `metrics.topic.dlt` | `metrics.dlt` | Kafka topic for DLT events |
| `metrics.record-id-field` | `recordId` | Field name for record identifier in messages (Map key or POJO getter) |
| `metrics.record-id-field-alt` | *(empty)* | Alternative field name for record identifier |

### 2. `kafka-metrics-monitor` (Web Dashboard)

Standalone Spring Boot application that consumes the metrics and provides:

| Feature | Description |
|---|---|
| **Real-time dashboard** | SSE-based live updates (no page refresh needed) |
| **Global metrics** | received, success, DLT counts per microservice |
| **Topic detail** | per-topic error breakdown with pagination |
| **DLT management** | search, filter, and reprocess dead letter messages |
| **REST API** | Full CRUD with Swagger UI at `/etl-metrics/swagger-ui` |
| **Health endpoint** | `/etl-metrics/actuator/health` for Kubernetes/container probes |

---

## Getting Started

### Prerequisites

- Java 21+
- Apache Kafka cluster (or use `docker-compose`)
- PostgreSQL 14+

### Quick Start (Monitor)

**1. Create the database schema:**

```sql
CREATE SCHEMA IF NOT EXISTS "METRICS";
```

**2. Configure environment** (copy `.env.example` to `.env` and adjust):

```bash
ENV_PROFILE=local
SERVER_PORT=8080
ENV_DATASOURCE_URL=jdbc:postgresql://localhost:5432/etl_metrics
ENV_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

**3. Run the monitor:**

```bash
./mvnw spring-boot:run -pl kafka-metrics-monitor
```

Or build and run the JAR:

```bash
./mvnw clean package -pl kafka-metrics-monitor
java -jar kafka-metrics-monitor/target/kafka-metrics-monitor.jar
```

### Database Tables

Created automatically via JPA (schema `METRICS`):

| Table | Purpose |
|---|---|
| `microservice_topic_metrics` | Per-topic counters (received, success, DLT) |
| `dlt_errors` | Dead letter error records with reprocess status |
| `levels` | ETL level definitions (1-8) |
| `level_runs` | ETL run history with timing |

### API Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/api/metrics/global` | Global summary |
| GET | `/api/metrics/microservices/{name}` | Microservice detail |
| GET | `/api/metrics/topics` | All topics |
| GET | `/api/metrics/topics/{name}` | Topic detail |
| GET | `/api/metrics/dlt/list` | DLT errors (paginated, filterable) |
| POST | `/api/metrics/dlt/reprocess/{id}` | Reprocess a single DLT error |
| POST | `/api/metrics/dlt/reprocess/batch` | Batch reprocess by ID, topic, or microservice |
| GET | `/api/metrics/sse` | SSE real-time event stream |
| DELETE | `/api/metrics/reset` | Reset all metrics |
| GET | `/actuator/health` | Health check |
| GET | `/actuator/info` | Application info |

---

## Docker

### Docker Compose (recommended)

Start everything (PostgreSQL + Kafka + Zookeeper + Monitor) with a single command:

```bash
docker compose up -d
```

This will:
- PostgreSQL 16 on port `5432`
- Kafka 7.7 on port `9092`
- Monitor on port `8080`

### Docker (Monitor only)

```bash
docker build -f kafka-metrics-monitor/Dockerfile -t etl-metrics-monitor .
docker run -p 8080:8080 --env-file .env etl-metrics-monitor
```

---

## Building

```bash
./mvnw clean verify
```

## Testing

```bash
# Run all tests (monitor uses H2 in-memory database for tests)
./mvnw test

# Run publisher tests only
./mvnw test -pl kafka-metrics-publisher

# Run monitor tests only
./mvnw test -pl kafka-metrics-monitor
```

---

## Publishing the Library

To publish `kafka-metrics-publisher` to Maven Central or a private registry:

```bash
./mvnw deploy -pl kafka-metrics-publisher
```

Configure your registry in the parent `pom.xml` under `<distributionManagement>`.

---

## Project Structure

```
etl-metrics/
├── kafka-metrics-publisher/     # Spring Boot Starter (library)
│   └── src/main/java/com/etl/metrics/
│       ├── annotation/          # @EnableETLKafkaMetrics
│       ├── aspect/              # AOP interceptor for @KafkaListener
│       ├── config/              # Auto-configuration, Kafka producer
│       └── service/             # Event publishing service
├── kafka-metrics-monitor/       # Web dashboard (application)
│   └── src/main/java/com/etl/metrics/
│       ├── config/              # Kafka consumer, DB migration, CORS
│       ├── consumer/            # Kafka batch consumers
│       ├── controller/          # REST endpoints
│       ├── dto/                 # API response DTOs
│       ├── entity/              # JPA entities
│       ├── repository/          # Spring Data repositories
│       └── service/             # Business logic
├── img/                         # Screenshots
├── docker-compose.yml           # Full stack (PG + Kafka + Monitor)
├── .env.example                 # Environment template
└── pom.xml                      # Multi-module parent
```

---

## Tech Stack

- **Java 21** with Records, Pattern Matching, Text Blocks
- **Spring Boot 3.5** with JPA, Kafka, AOP, Actuator
- **Apache Kafka 7.7** for event streaming
- **PostgreSQL 16** for persistence
- **Hibernate 6** with JPA 3
- **Swagger/OpenAPI** for API documentation
- **SSE (Server-Sent Events)** for real-time UI updates
- **Docker** with multi-stage builds (custom jlink JRE)

---

## License

MIT
