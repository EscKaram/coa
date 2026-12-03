"""Каталог схем событий из каталога schemas/.

Соглашение об именах: schemas/<event_type в нижнем регистре>.v<N>.avsc, например product_received.v2.avsc —
версия 2 события PRODUCT_RECEIVED. Номер N совпадает с версией субъекта в Schema Registry: app.bootstrap
регистрирует файлы по возрастанию N и проверяет, что Schema Registry присвоил именно эту версию.

Все типы событий публикуются в один топик, поэтому субъект строится по TopicRecordNameStrategy:
<topic>-<namespace>.<name>, например warehouse-events-warehouse.events.ProductReceived. У каждого типа
события своя история версий и своя проверка совместимости.
"""

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_FILE_RE = re.compile(r"^(?P<name>[a-z_]+)\.v(?P<version>\d+)\.avsc$")

EVENT_TYPES = (
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
    "ORDER_CREATED",
    "ORDER_COMPLETED",
)

# События заказа партиционируются по order_id, остальные — по product_id (см. README, «Ключ партиционирования»).
ORDER_EVENT_TYPES = frozenset({"ORDER_CREATED", "ORDER_COMPLETED"})


@dataclass(frozen=True)
class SchemaFile:
    event_type: str
    version: int
    full_name: str
    text: str
    schema: dict[str, Any] = field(repr=False)
    path: Path

    @property
    def field_names(self) -> frozenset[str]:
        return frozenset(f["name"] for f in self.schema["fields"])


def subject_for(topic: str, full_name: str) -> str:
    """TopicRecordNameStrategy: <topic>-<полное имя записи>."""
    return f"{topic}-{full_name}"


def load_catalog(schema_dir: Path) -> dict[str, dict[int, SchemaFile]]:
    """event_type → {версия → файл схемы}. Проверяет полноту и непрерывность версий."""
    catalog: dict[str, dict[int, SchemaFile]] = {}
    full_names: dict[str, str] = {}
    for path in sorted(Path(schema_dir).glob("*.avsc")):
        match = _FILE_RE.match(path.name)
        if not match:
            raise ValueError(f"unexpected schema file name: {path.name}")
        event_type = match["name"].upper()
        if event_type not in EVENT_TYPES:
            raise ValueError(f"{path.name}: unknown event type {event_type}")
        text = path.read_text(encoding="utf-8")
        schema = json.loads(text)
        full_name = f"{schema['namespace']}.{schema['name']}"
        if full_names.setdefault(event_type, full_name) != full_name:
            raise ValueError(f"{path.name}: record name {full_name} differs from other versions of {event_type}")
        version = int(match["version"])
        catalog.setdefault(event_type, {})[version] = SchemaFile(event_type, version, full_name, text, schema, path)

    missing = set(EVENT_TYPES) - set(catalog)
    if missing:
        raise ValueError(f"no schema files for {sorted(missing)} in {schema_dir}")
    for event_type, versions in catalog.items():
        if sorted(versions) != list(range(1, len(versions) + 1)):
            raise ValueError(f"{event_type}: schema versions must be 1..N without gaps, got {sorted(versions)}")
    return catalog


def event_type_by_full_name(catalog: dict[str, dict[int, SchemaFile]]) -> dict[str, str]:
    return {next(iter(versions.values())).full_name: event_type for event_type, versions in catalog.items()}
