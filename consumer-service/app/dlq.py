"""Публикация необрабатываемых событий в warehouse-events-dlq (пункт 7).

Значение — JSON, а не Avro: в DLQ попадают и сообщения, которые не удалось разобрать по схеме, а их
нельзя записать схемой события. Исходное сообщение сохраняется полностью: разобранные поля
(original_event, если разбор удался) и исходные байты в base64 (original_message.value_base64) —
по ним событие можно переотправить в warehouse-events без потерь. Ключ сообщения DLQ совпадает с ключом
исходного.

Offset исходного сообщения коммитится только после подтверждения записи в DLQ (acks=all). Если DLQ
недоступен, событие повторяется (TransientError), а не теряется.
"""

import base64
import json
import logging
import uuid
from datetime import date, datetime, timezone
from typing import Any

from confluent_kafka import KafkaException, Producer

from .config import Settings
from .decoder import DecodedEvent
from .errors import EventRejected, TransientError

logger = logging.getLogger("consumer.dlq")


def to_jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    if isinstance(value, (uuid.UUID, date)):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    return value


def iso_now() -> str:
    return to_jsonable(datetime.now(timezone.utc))


class DlqPublisher:
    def __init__(self, settings: Settings):
        self._settings = settings
        self.topic = settings.dlq_topic
        self._producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "warehouse-consumer-dlq",
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 0,
                "delivery.timeout.ms": 10000,
            }
        )

    def build_record(self, msg, error: EventRejected, decoded: DecodedEvent | None) -> dict[str, Any]:
        timestamp_type, timestamp_ms = msg.timestamp()
        headers = {k: (v.decode(errors="replace") if v is not None else None) for k, v in (msg.headers() or [])}
        original_event = None
        if decoded is not None:
            original_event = {
                "event_type": decoded.event_type,
                "schema_subject": decoded.subject,
                "schema_version": decoded.schema_version,
                "schema_id": decoded.schema_id,
                **to_jsonable(decoded.data),
            }
        record = {
            "original_event": original_event,
            "original_message": {
                "key": msg.key().decode(errors="replace") if msg.key() is not None else None,
                "value_base64": base64.b64encode(msg.value() or b"").decode(),
                "headers": headers,
            },
            "error_reason": error.reason,
            "error_code": error.code,
            "error_details": to_jsonable(error.details),
            "failed_at": iso_now(),
            "consumer_group": self._settings.consumer_group,
            "kafka_metadata": {
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "timestamp": timestamp_ms if timestamp_type else None,
            },
        }
        if error.stacktrace:
            record["stacktrace"] = error.stacktrace
        return record

    def publish(self, msg, error: EventRejected, decoded: DecodedEvent | None) -> dict[str, Any]:
        record = self.build_record(msg, error, decoded)
        delivery: dict[str, Any] = {}

        def on_delivery(err, delivered) -> None:
            delivery["error"] = err
            if err is None:
                delivery["partition"], delivery["offset"] = delivered.partition(), delivered.offset()

        try:
            self._producer.produce(
                self.topic,
                key=msg.key(),
                value=json.dumps(record, ensure_ascii=False).encode(),
                headers=[("error_code", error.code.encode()), ("source_topic", msg.topic().encode())],
                on_delivery=on_delivery,
            )
            remaining = self._producer.flush(15)
        except (KafkaException, BufferError) as exc:
            raise TransientError(f"dlq produce failed: {exc}", "dlq") from exc
        if remaining or delivery.get("error") is not None or "partition" not in delivery:
            raise TransientError(f"dlq delivery failed: {delivery.get('error') or 'timeout'}", "dlq")
        return delivery

    def close(self) -> None:
        self._producer.flush(10)
