# ETL Metrics

> Framework Spring Boot para monitorear métricas de consumidores Kafka con **dashboard en tiempo real** y **reprocesamiento de DLT**.

![Java 21](https://img.shields.io/badge/Java-21-%23ED8B00?logo=openjdk)
![Spring Boot 3.5](https://img.shields.io/badge/Spring%20Boot-3.5-%236DB33F?logo=springboot)
![Kafka](https://img.shields.io/badge/Kafka-7.7-%23231F20?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-%234169E1?logo=postgresql)
![License](https://img.shields.io/badge/Licencia-MIT-green)

---

## Capturas de pantalla

### Dashboard Global
![Dashboard Global](img/General.png)

### Métricas por Topic
![Topic Metrics](img/Topics.png)

### Gestión de Errores DLT
![DLT Errors](img/DLT%20Errors.png)

---

## Arquitectura

```
┌─────────────────────────┐     ┌──────────────────────────────┐
│  Tu Microservicio       │     │  kafka-metrics-publisher     │
│  (Spring Boot + Kafka)  │────▶│  (Spring Boot Starter)       │
│                         │     │                              │
│  @KafkaListener         │     │  Publica en topics Kafka:    │
│   onMessage()           │     │  - metrics.received          │
│                         │     │  - metrics.success           │
│                         │     │  - metrics.dlt               │
└─────────────────────────┘     └──────────┬───────────────────┘
                                           │
                                           ▼
                               ┌──────────────────────────┐
                               │  kafka-metrics-monitor    │
                               │  (Dashboard Web)         │
                               │                          │
                               │  Consume topics métricos  │
                               │  Almacena en PostgreSQL   │
                               │  Actualizaciones SSE      │
                               │  API de reprocesamiento   │
                               └──────────────────────────┘
```

---

## Módulos

### 1. `kafka-metrics-publisher` (Spring Boot Starter)

Publica automáticamente métricas de consumidores Kafka a topics mediante AOP. Agrégala a cualquier proyecto Spring Boot que consuma mensajes de Kafka.

**Agregar a tu proyecto:**

```xml
<dependency>
    <groupId>com.etl.metrics</groupId>
    <artifactId>kafka-metrics-publisher</artifactId>
    <version>1.0.0</version>
</dependency>
```

**Habilitarlo:**

```java
@EnableETLKafkaMetrics
@SpringBootApplication
public class MiAplicacion { ... }
```

O en `application.yml`:

```yaml
metrics:
  enabled: true
```

**Cómo funciona:**

1. El aspecto AOP intercepta métodos anotados con `@KafkaListener`
2. **Antes** de procesar: publica un evento `received` a `metrics.received`
3. **Después** de procesar exitosamente: publica un evento `success` a `metrics.success`
4. **En excepción**: publica un evento `dlt` a `metrics.dlt` con detalles del error

**Propiedades de configuración:**

| Propiedad | Valor por defecto | Descripción |
|---|---|---|
| `metrics.enabled` | `false` | Habilita el publicador de métricas |
| `metrics.topic.received` | `metrics.received` | Topic Kafka para eventos recibidos |
| `metrics.topic.success` | `metrics.success` | Topic Kafka para eventos exitosos |
| `metrics.topic.dlt` | `metrics.dlt` | Topic Kafka para eventos DLT |
| `metrics.record-id-field` | `recordId` | Nombre del campo identificador en los mensajes (clave Map o getter POJO) |
| `metrics.record-id-field-alt` | *(vacío)* | Nombre alternativo del campo identificador |

### 2. `kafka-metrics-monitor` (Dashboard Web)

Aplicación Spring Boot independiente que consume las métricas y provee:

| Característica | Descripción |
|---|---|
| **Dashboard en tiempo real** | Actualizaciones SSE sin recargar la página |
| **Métricas globales** | Conteos de recibidos, exitosos y DLT por microservicio |
| **Detalle por topic** | Desglose de errores por topic con paginación |
| **Gestión de DLT** | Buscar, filtrar y reprocesar mensajes en cola de mensajes muertos |
| **API REST** | CRUD completo con Swagger UI en `/etl-metrics/swagger-ui` |
| **Health endpoint** | `/etl-metrics/actuator/health` para sondeos Kubernetes |

---

## Primeros pasos

### Prerrequisitos

- Java 21+
- Clúster Apache Kafka (o usar `docker-compose`)
- PostgreSQL 14+

### Inicio rápido (Monitor)

**1. Crear el esquema de base de datos:**

```sql
CREATE SCHEMA IF NOT EXISTS "METRICS";
```

**2. Configurar el entorno** (copiar `.env.example` a `.env` y ajustar):

```bash
ENV_PROFILE=local
SERVER_PORT=8080
ENV_DATASOURCE_URL=jdbc:postgresql://localhost:5432/etl_metrics
ENV_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

**3. Ejecutar el monitor:**

```bash
./mvnw spring-boot:run -pl kafka-metrics-monitor
```

O compilar y ejecutar el JAR:

```bash
./mvnw clean package -pl kafka-metrics-monitor
java -jar kafka-metrics-monitor/target/kafka-metrics-monitor.jar
```

### Tablas de base de datos

Creadas automáticamente vía JPA (esquema `METRICS`):

| Tabla | Propósito |
|---|---|
| `microservice_topic_metrics` | Contadores por topic (recibidos, exitosos, DLT) |
| `dlt_errors` | Registros de errores DLT con estado de reproceso |
| `levels` | Definiciones de niveles ETL (1-8) |
| `level_runs` | Historial de ejecuciones ETL con tiempos |

### Endpoints de la API

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/api/metrics/global` | Resumen global |
| GET | `/api/metrics/microservices/{name}` | Detalle de microservicio |
| GET | `/api/metrics/topics` | Todos los topics |
| GET | `/api/metrics/topics/{name}` | Detalle de topic |
| GET | `/api/metrics/dlt/list` | Errores DLT (paginados, filtrables) |
| POST | `/api/metrics/dlt/reprocess/{id}` | Reprocesar un error DLT |
| POST | `/api/metrics/dlt/reprocess/batch` | Reprocesamiento por lote |
| GET | `/api/metrics/sse` | Eventos SSE en tiempo real |
| DELETE | `/api/metrics/reset` | Reiniciar todas las métricas |
| GET | `/actuator/health` | Health check |
| GET | `/actuator/info` | Información de la aplicación |

---

## Docker

### Docker Compose (recomendado)

Inicia todo (PostgreSQL + Kafka + Zookeeper + Monitor) con un solo comando:

```bash
docker compose up -d
```

Esto iniciará:
- PostgreSQL 16 en el puerto `5432`
- Kafka 7.7 en el puerto `9092`
- Monitor en el puerto `8080`

### Docker (solo Monitor)

```bash
docker build -f kafka-metrics-monitor/Dockerfile -t etl-metrics-monitor .
docker run -p 8080:8080 --env-file .env etl-metrics-monitor
```

---

## Compilar

```bash
./mvnw clean verify
```

## Pruebas

```bash
# Ejecutar todas las pruebas (monitor usa H2 in-memory para tests)
./mvnw test

# Solo pruebas del publisher
./mvnw test -pl kafka-metrics-publisher

# Solo pruebas del monitor
./mvnw test -pl kafka-metrics-monitor
```

---

## Publicar la librería

Para publicar `kafka-metrics-publisher` en Maven Central o un registro privado:

```bash
./mvnw deploy -pl kafka-metrics-publisher
```

Configura tu registro en el `pom.xml` raíz bajo `<distributionManagement>`.

---

## Estructura del proyecto

```
etl-metrics/
├── kafka-metrics-publisher/     # Spring Boot Starter (librería)
│   └── src/main/java/com/etl/metrics/
│       ├── annotation/          # @EnableETLKafkaMetrics
│       ├── aspect/              # Interceptor AOP para @KafkaListener
│       ├── config/              # Auto-configuración, productor Kafka
│       └── service/             # Servicio de publicación de eventos
├── kafka-metrics-monitor/       # Dashboard Web (aplicación)
│   └── src/main/java/com/etl/metrics/
│       ├── config/              # Consumidor Kafka, migración DB, CORS
│       ├── consumer/            # Consumidores batch Kafka
│       ├── controller/          # Endpoints REST
│       ├── dto/                 # DTOs de respuesta API
│       ├── entity/              # Entidades JPA
│       ├── repository/          # Repositorios Spring Data
│       └── service/             # Lógica de negocio
├── img/                         # Capturas de pantalla
├── docker-compose.yml           # Stack completo (PG + Kafka + Monitor)
├── .env.example                 # Plantilla de entorno
└── pom.xml                      # Padre multi-módulo
```

---

## Stack tecnológico

- **Java 21** con Records, Pattern Matching, Text Blocks
- **Spring Boot 3.5** con JPA, Kafka, AOP, Actuator
- **Apache Kafka 7.7** para streaming de eventos
- **PostgreSQL 16** para persistencia
- **Hibernate 6** con JPA 3
- **Swagger/OpenAPI** para documentación de API
- **SSE (Server-Sent Events)** para actualizaciones en tiempo real
- **Docker** con compilación multi-etapa (JRE personalizado con jlink)

---

## Licencia

MIT
