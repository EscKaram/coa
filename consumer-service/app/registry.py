"""Клиент Schema Registry для чтения: схема записи по её id из заголовка сообщения.

GET /schemas/ids/{id}           — текст схемы, которой продюсер сериализовал сообщение;
GET /schemas/ids/{id}/versions  — под какими субъектами и версиями она зарегистрирована.
Ответы кешируются навсегда: схема с данным id в Schema Registry неизменна.
"""

import json
import logging
import threading
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

import fastavro

from .errors import DeserializationError, TransientError

logger = logging.getLogger("consumer.registry")


@dataclass(frozen=True)
class WriterSchema:
    schema_id: int
    full_name: str
    subject: str
    version: int
    parsed: Any


class SchemaRegistryClient:
    def __init__(self, url: str, topic: str, timeout_s: float = 5.0):
        self._url = url
        self._topic = topic
        self._timeout = timeout_s
        self._cache: dict[int, WriterSchema] = {}
        self._lock = threading.Lock()

    def _get(self, path: str) -> Any:
        try:
            with urllib.request.urlopen(self._url + path, timeout=self._timeout) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise TransientError(f"schema registry returned HTTP {exc.code} for {path}", "schema_registry") from exc
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TransientError(f"schema registry unavailable: {exc}", "schema_registry") from exc

    def writer_schema(self, schema_id: int) -> WriterSchema:
        with self._lock:
            cached = self._cache.get(schema_id)
        if cached is not None:
            return cached

        body = self._get(f"/schemas/ids/{schema_id}")
        if body is None:
            raise DeserializationError(f"schema id {schema_id} is not registered", {"schema_id": schema_id})
        if body.get("schemaType", "AVRO") != "AVRO":
            raise DeserializationError(f"schema id {schema_id} is not Avro", {"schema_id": schema_id})
        schema = json.loads(body["schema"])
        full_name = f"{schema.get('namespace', '')}.{schema.get('name', '')}".lstrip(".")
        expected_subject = f"{self._topic}-{full_name}"
        versions = self._get(f"/schemas/ids/{schema_id}/versions") or []
        match = next((v for v in versions if v["subject"] == expected_subject), None)
        if match is None:
            raise DeserializationError(
                f"schema id {schema_id} ({full_name}) is not registered under subject {expected_subject}",
                {"schema_id": schema_id, "subjects": versions},
                code="UNKNOWN_SCHEMA",
            )
        writer = WriterSchema(schema_id, full_name, match["subject"], int(match["version"]), fastavro.parse_schema(schema))
        with self._lock:
            self._cache[schema_id] = writer
        logger.info(
            "writer schema loaded",
            extra={"schema_id": schema_id, "subject": writer.subject, "version": writer.version},
        )
        return writer
