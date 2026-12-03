"""Настройки Consumer Service, lag exporter и миграций из переменных окружения."""

import os
from dataclasses import dataclass
from pathlib import Path


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    http_port: int
    log_level: str

    kafka_bootstrap_servers: str
    schema_registry_url: str
    topic: str
    dlq_topic: str
    consumer_group: str
    schema_dir: Path

    cassandra_contact_points: tuple[str, ...]
    cassandra_port: int
    cassandra_local_dc: str
    cassandra_keyspace: str
    # Уровни согласованности (пункт 8): запись QUORUM, чтение QUORUM — см. README.
    cassandra_write_consistency: str
    cassandra_read_consistency: str
    cassandra_request_timeout_s: float
    expected_cassandra_nodes: int
    migrations_dir: Path

    # Повтор записи того же batch при временной ошибке Cassandra (внутри обработки одного события).
    write_attempts: int
    # Пауза перед повторным чтением события после временной ошибки (Cassandra, Schema Registry, DLQ).
    retry_backoff_base_ms: int
    retry_backoff_max_ms: int
    # Событие с временем дальше этого в будущем отклоняется в DLQ: иначе оно сделало бы «устаревшими»
    # все последующие события той же строки остатка.
    max_future_skew_s: int
    # Слияние партиций по CreateTime (merger.py): сколько ждать партицию с непрочитанными сообщениями и
    # сколько сообщений держать в буфере партиции, прежде чем поставить её на паузу.
    merge_max_idle_ms: int
    max_buffered_per_partition: int

    lag_interval_s: float
    zones_refresh_s: float

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            http_port=_int("HTTP_PORT", 8080),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
            schema_registry_url=os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/"),
            topic=os.environ.get("KAFKA_TOPIC", "warehouse-events"),
            dlq_topic=os.environ.get("DLQ_TOPIC", "warehouse-events-dlq"),
            consumer_group=os.environ.get("CONSUMER_GROUP", "warehouse-state-consumer"),
            schema_dir=Path(os.environ.get("SCHEMA_DIR", "/srv/schemas")),
            cassandra_contact_points=tuple(
                h.strip() for h in os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra-1").split(",") if h.strip()
            ),
            cassandra_port=_int("CASSANDRA_PORT", 9042),
            cassandra_local_dc=os.environ.get("CASSANDRA_LOCAL_DC", "dc1"),
            cassandra_keyspace=os.environ.get("CASSANDRA_KEYSPACE", "warehouse"),
            cassandra_write_consistency=os.environ.get("CASSANDRA_WRITE_CONSISTENCY", "QUORUM"),
            cassandra_read_consistency=os.environ.get("CASSANDRA_READ_CONSISTENCY", "QUORUM"),
            cassandra_request_timeout_s=_float("CASSANDRA_REQUEST_TIMEOUT_S", 10.0),
            expected_cassandra_nodes=_int("CASSANDRA_EXPECTED_NODES", 3),
            migrations_dir=Path(os.environ.get("MIGRATIONS_DIR", "/srv/migrations")),
            write_attempts=_int("CASSANDRA_WRITE_ATTEMPTS", 5),
            retry_backoff_base_ms=_int("RETRY_BACKOFF_BASE_MS", 200),
            retry_backoff_max_ms=_int("RETRY_BACKOFF_MAX_MS", 5000),
            max_future_skew_s=_int("MAX_FUTURE_SKEW_SECONDS", 24 * 3600),
            merge_max_idle_ms=_int("MERGE_MAX_IDLE_MS", 1000),
            max_buffered_per_partition=_int("MAX_BUFFERED_PER_PARTITION", 1000),
            lag_interval_s=_float("LAG_INTERVAL_SECONDS", 5.0),
            zones_refresh_s=_float("ZONES_REFRESH_SECONDS", 30.0),
        )
