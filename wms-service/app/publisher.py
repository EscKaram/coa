"""Публикация событий в Kafka: Avro в формате Confluent (magic byte 0 + id схемы + тело), acks=all.

Схемы для записи берутся из Schema Registry, а не из локальных файлов: продюсер пишет только версиями,
которые уже зарегистрированы (app.bootstrap) и прошли проверку совместимости. Незарегистрированная версия —
ошибка запроса, а не новая версия схемы.

Ключ сообщения: product_id для товарных событий и order_id для событий заказа. Все события одного товара
попадают в одну партицию и читаются consumer в порядке публикации.
"""

import io
import json
import logging
import struct
import threading
import time
from concurrent.futures import Future
from dataclasses import dataclass
from typing import Any

import fastavro
import fastavro.validation
import httpx
from confluent_kafka import KafkaError, KafkaException, Producer

from whcommon.catalog import load_catalog, subject_for

from .config import Settings

logger = logging.getLogger("wms.publisher")


class PublishError(Exception):
    """Событие не записано в Kafka."""


class SchemaValidationError(Exception):
    def __init__(self, details: list[dict[str, str]]):
        super().__init__("event does not match the registered schema")
        self.details = details


@dataclass(frozen=True)
class WriterSchema:
    subject: str
    version: int
    schema_id: int
    parsed: Any
    field_names: frozenset[str]


@dataclass(frozen=True)
class PublishResult:
    topic: str
    partition: int
    offset: int
    key: str
    schema: WriterSchema


class SchemaCatalog:
    """Версии схем каждого типа события, зарегистрированные в Schema Registry: event_type → {версия → схема}."""

    def __init__(self, settings: Settings):
        local = load_catalog(settings.schema_dir)
        self.by_type: dict[str, dict[int, WriterSchema]] = {}
        with httpx.Client(base_url=settings.schema_registry_url, timeout=10) as client:
            for event_type, files in local.items():
                subject = subject_for(settings.topic, files[1].full_name)
                versions = client.get(f"/subjects/{subject}/versions")
                versions.raise_for_status()
                self.by_type[event_type] = {}
                for version in versions.json():
                    body = client.get(f"/subjects/{subject}/versions/{version}").json()
                    schema = json.loads(body["schema"])
                    self.by_type[event_type][version] = WriterSchema(
                        subject=subject,
                        version=version,
                        schema_id=body["id"],
                        parsed=fastavro.parse_schema(schema),
                        field_names=frozenset(f["name"] for f in schema["fields"]),
                    )

    def get(self, event_type: str, version: int | None) -> WriterSchema:
        versions = self.by_type[event_type]
        if version is None:
            return versions[max(versions)]
        if version not in versions:
            raise SchemaValidationError(
                [{"field": "schema_version", "message": f"{event_type} has versions {sorted(versions)}"}]
            )
        return versions[version]

    def summary(self) -> dict[str, dict[str, Any]]:
        return {
            event_type: {
                "subject": next(iter(versions.values())).subject,
                "versions": {v: s.schema_id for v, s in sorted(versions.items())},
                "latest": max(versions),
            }
            for event_type, versions in self.by_type.items()
        }


def serialize(schema: WriterSchema, record: dict[str, Any]) -> bytes:
    buffer = io.BytesIO()
    buffer.write(struct.pack(">bI", 0, schema.schema_id))
    fastavro.schemaless_writer(buffer, schema.parsed, record)
    return buffer.getvalue()


class EventPublisher:
    def __init__(self, settings: Settings):
        self._settings = settings
        self.topic = settings.topic
        self.schemas = SchemaCatalog(settings)
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "wms-service",
                "acks": "all",
                "enable.idempotence": True,
                "max.in.flight.requests.per.connection": 5,
                "delivery.timeout.ms": settings.delivery_timeout_ms,
                "linger.ms": 2,
            }
        )
        self._stop = threading.Event()
        self._poll_thread = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poll_thread.start()
        logger.info("producer ready", extra={"topic": self.topic, "schemas": self.schemas.summary()})

    @classmethod
    def create_with_retry(cls, settings: Settings, attempts: int = 60, delay_s: float = 2.0) -> "EventPublisher":
        """Schema Registry и Kafka могут подняться позже сервиса — ждём их, а не падаем."""
        for attempt in range(1, attempts + 1):
            try:
                return cls(settings)
            except Exception as exc:  # noqa: BLE001 — любая ошибка старта повторяется
                if attempt == attempts:
                    raise
                logger.warning("producer init failed, retrying", extra={"attempt": attempt, "error": str(exc)})
                time.sleep(delay_s)
        raise AssertionError("unreachable")

    def validate(self, schema: WriterSchema, record: dict[str, Any]) -> None:
        extra = sorted(k for k, v in record.items() if k not in schema.field_names and v is not None)
        if extra:
            raise SchemaValidationError(
                [{"field": k, "message": f"not in {schema.subject} version {schema.version}"} for k in extra]
            )
        for key in list(record):
            if key not in schema.field_names:
                del record[key]
        try:
            fastavro.validation.validate(record, schema.parsed, raise_errors=True)
        except fastavro.validation.ValidationError as exc:
            raise SchemaValidationError([{"field": "event", "message": str(err)} for err in exc.errors]) from exc

    def _poll_loop(self) -> None:
        # Колбэки доставки вызываются из poll(); отдельный поток не блокирует event loop.
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def produce(
        self, event_type: str, record: dict[str, Any], key: str, schema_version: int | None
    ) -> tuple[Future, WriterSchema]:
        """Проверяет запись по схеме и отдаёт её librdkafka. Future завершается подтверждением брокера."""
        schema = self.schemas.get(event_type, schema_version)
        self.validate(schema, record)
        value = serialize(schema, record)
        future: Future = Future()

        def on_delivery(err: KafkaError | None, msg) -> None:
            if err is not None:
                future.set_exception(KafkaException(err))
            else:
                future.set_result((msg.partition(), msg.offset()))

        headers = [("event_type", event_type.encode()), ("event_id", str(record["event_id"]).encode())]
        self._producer.produce(self.topic, key=key.encode(), value=value, headers=headers, on_delivery=on_delivery)
        return future, schema

    def publish(
        self, event_type: str, record: dict[str, Any], key: str, schema_version: int | None = None
    ) -> PublishResult:
        future, schema = self.produce(event_type, record, key, schema_version)
        try:
            partition, offset = future.result(timeout=self._settings.delivery_timeout_ms / 1000 + 5)
        except Exception as exc:  # noqa: BLE001
            logger.error(
                "event publish failed",
                extra={"event_id": str(record["event_id"]), "event_type": event_type, "error": str(exc)},
            )
            raise PublishError(str(exc)) from exc
        return PublishResult(self.topic, partition, offset, key, schema)

    def is_ready(self, timeout: float = 2.0) -> bool:
        try:
            metadata = self._producer.list_topics(self.topic, timeout=timeout)
        except KafkaException:
            return False
        topic = metadata.topics.get(self.topic)
        return topic is not None and topic.error is None and len(topic.partitions) > 0

    def close(self) -> None:
        remaining = self._producer.flush(10)
        self._stop.set()
        self._poll_thread.join(timeout=2)
        logger.info("producer closed", extra={"undelivered": remaining})
