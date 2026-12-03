"""Разбор сообщения Kafka: формат Confluent (байт 0, 4 байта id схемы, тело Avro) → словарь полей.

Тело читается с разрешением схем Avro: схема записи — та, которой писал продюсер (по id из Schema Registry),
схема чтения — последняя версия этого типа события, известная consumer (schemas/*.avsc). Событие v1
ProductReceived читается схемой v2, и отсутствующее в нём поле supplier_id получает значение по умолчанию null.
Это и есть BACKWARD-совместимость: новый consumer читает старые данные. Версию схемы записи consumer тоже
знает (из Schema Registry) и передаёт дальше, в явную обработку версий (events.py).
"""

import io
import struct
from dataclasses import dataclass
from typing import Any

import fastavro

from whcommon.catalog import SchemaFile, event_type_by_full_name

from .errors import DeserializationError
from .registry import SchemaRegistryClient


@dataclass(frozen=True)
class DecodedEvent:
    event_type: str
    schema_id: int
    schema_version: int
    subject: str
    data: dict[str, Any]


class Decoder:
    def __init__(self, registry: SchemaRegistryClient, catalog: dict[str, dict[int, SchemaFile]]):
        self._registry = registry
        self._event_types = event_type_by_full_name(catalog)
        self._readers = {
            event_type: fastavro.parse_schema(versions[max(versions)].schema)
            for event_type, versions in catalog.items()
        }
        self.reader_versions = {event_type: max(versions) for event_type, versions in catalog.items()}

    def decode(self, value: bytes | None) -> DecodedEvent:
        if not value:
            raise DeserializationError("empty message value")
        if len(value) < 5 or value[0] != 0:
            raise DeserializationError(
                "message is not in Confluent Avro wire format (expected magic byte 0 and a 4-byte schema id)",
                {"value_prefix_hex": value[:16].hex()},
            )
        schema_id = struct.unpack(">I", value[1:5])[0]
        writer = self._registry.writer_schema(schema_id)
        event_type = self._event_types.get(writer.full_name)
        if event_type is None:
            raise DeserializationError(
                f"record {writer.full_name} is not a known warehouse event",
                {"schema_id": schema_id, "subject": writer.subject},
                code="UNKNOWN_EVENT_TYPE",
            )
        payload = io.BytesIO(value[5:])
        try:
            data = fastavro.schemaless_reader(payload, writer.parsed, self._readers[event_type])
        except Exception as exc:  # noqa: BLE001 — любые ошибки разбора тела одинаково означают битое сообщение
            raise DeserializationError(
                f"cannot decode Avro body with schema id {schema_id}: {type(exc).__name__}: {exc}",
                {"schema_id": schema_id, "subject": writer.subject, "version": writer.version},
            ) from exc
        if payload.tell() != len(value) - 5:
            raise DeserializationError(
                f"{len(value) - 5 - payload.tell()} trailing bytes after the Avro record",
                {"schema_id": schema_id, "subject": writer.subject, "version": writer.version},
            )
        return DecodedEvent(event_type, schema_id, writer.version, writer.subject, data)
