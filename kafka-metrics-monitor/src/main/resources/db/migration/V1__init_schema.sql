CREATE SCHEMA IF NOT EXISTS "METRICS";

CREATE TABLE IF NOT EXISTS "METRICS"."microservice_topic_metrics" (
    id BIGSERIAL PRIMARY KEY,
    microservice_name VARCHAR(100) NOT NULL,
    topic_name VARCHAR(255) NOT NULL,
    received_count BIGINT NOT NULL DEFAULT 0,
    success_count BIGINT NOT NULL DEFAULT 0,
    dlt_count BIGINT NOT NULL DEFAULT 0,
    success_reprocess_count BIGINT NOT NULL DEFAULT 0,
    last_updated TIMESTAMP NOT NULL DEFAULT NOW(),
    original_type_header_id VARCHAR(100),
    last_message_timestamp BIGINT,
    UNIQUE (microservice_name, topic_name)
);

CREATE TABLE IF NOT EXISTS "METRICS"."dlt_errors" (
    id BIGSERIAL PRIMARY KEY,
    microservice_name VARCHAR(100) NOT NULL,
    topic_name VARCHAR(255) NOT NULL,
    error_type VARCHAR(200) NOT NULL,
    error_message TEXT NOT NULL,
    record_key VARCHAR(100),
    occurred_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    original_value VARCHAR(1000),
    reprocess_count INTEGER NOT NULL DEFAULT 0,
    last_reprocessed_at TIMESTAMP,
    last_reprocess_result VARCHAR(20),
    reprocessed_successfully BOOLEAN NOT NULL DEFAULT FALSE,
    original_type_header_id VARCHAR(100)
);

CREATE INDEX IF NOT EXISTS idx_dlt_errors_ms ON "METRICS"."dlt_errors" (microservice_name);
CREATE INDEX IF NOT EXISTS idx_dlt_errors_topic ON "METRICS"."dlt_errors" (topic_name);
CREATE INDEX IF NOT EXISTS idx_dlt_errors_occurred ON "METRICS"."dlt_errors" (occurred_at DESC);

CREATE TABLE IF NOT EXISTS "METRICS"."levels" (
    id BIGSERIAL PRIMARY KEY,
    name VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS "METRICS"."level_runs" (
    id BIGINT PRIMARY KEY,
    level_name VARCHAR(100) NOT NULL,
    version_name VARCHAR(150) NOT NULL,
    start_time TIMESTAMP NOT NULL,
    end_time TIMESTAMP,
    duration BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    last_updated TIMESTAMP NOT NULL,
    total_received BIGINT NOT NULL DEFAULT 0,
    total_success BIGINT NOT NULL DEFAULT 0,
    total_dlt BIGINT NOT NULL DEFAULT 0,
    real_end_time TIMESTAMP WITHOUT TIME ZONE,
    real_duration BIGINT,
    topic_filter VARCHAR(50) DEFAULT 'TODOS'
);
