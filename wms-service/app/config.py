"""Настройки WMS Service и однократной инициализации (python -m app.bootstrap) из переменных окружения."""

import os
from dataclasses import dataclass
from pathlib import Path


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _bool(name: str, default: bool) -> bool:
    return os.environ.get(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Settings:
    http_port: int
    log_level: str

    kafka_bootstrap_servers: str
    schema_registry_url: str
    topic: str
    dlq_topic: str
    schema_dir: Path
    delivery_timeout_ms: int

    # Создание топиков (app.bootstrap).
    topic_partitions: int
    dlq_partitions: int
    topic_replication_factor: int
    topic_min_insync_replicas: int
    topic_retention_ms: int
    dlq_retention_ms: int
    expected_brokers: int

    generator_enabled: bool
    generator_rate: float
    generator_seed: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            http_port=_int("PORT", 8000),
            log_level=os.environ.get("LOG_LEVEL", "INFO"),
            kafka_bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092"),
            schema_registry_url=os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081").rstrip("/"),
            topic=os.environ.get("KAFKA_TOPIC", "warehouse-events"),
            dlq_topic=os.environ.get("DLQ_TOPIC", "warehouse-events-dlq"),
            schema_dir=Path(os.environ.get("SCHEMA_DIR", "/srv/schemas")),
            delivery_timeout_ms=_int("PUBLISH_DELIVERY_TIMEOUT_MS", 10000),
            topic_partitions=_int("TOPIC_PARTITIONS", 3),
            dlq_partitions=_int("DLQ_PARTITIONS", 1),
            topic_replication_factor=_int("TOPIC_REPLICATION_FACTOR", 1),
            topic_min_insync_replicas=_int("TOPIC_MIN_INSYNC_REPLICAS", 1),
            topic_retention_ms=_int("TOPIC_RETENTION_MS", 7 * 24 * 3600 * 1000),
            dlq_retention_ms=_int("DLQ_RETENTION_MS", 30 * 24 * 3600 * 1000),
            expected_brokers=_int("KAFKA_EXPECTED_BROKERS", 1),
            generator_enabled=_bool("GENERATOR_ENABLED", True),
            generator_rate=_float("GENERATOR_RATE", 5.0),
            generator_seed=_int("GENERATOR_SEED", 42),
        )
