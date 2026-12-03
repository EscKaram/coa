"""Модульные тесты разбора событий: версии схемы (пункт 10), проверка полей (пункт 7), состав batch (пункт 5)."""

import io
import os
import struct
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import fastavro
import pytest

from app.decoder import DecodedEvent, Decoder
from app.errors import DeserializationError, ValidationError
from app.events import ProductReceived, parse_event
from app.registry import WriterSchema
from whcommon.catalog import load_catalog

SCHEMA_DIR = Path(os.environ.get("SCHEMA_DIR", "/srv/consumer/schemas"))
NOW = datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc)
SKEW = timedelta(days=1)


class FakeRegistry:
    """Schema Registry в памяти: id = 100 * номер типа + версия."""

    def __init__(self, catalog):
        self.by_id = {}
        for n, (_event_type, versions) in enumerate(sorted(catalog.items()), start=1):
            for version, schema_file in versions.items():
                schema_id = 100 * n + version
                self.by_id[schema_id] = WriterSchema(
                    schema_id, schema_file.full_name, f"warehouse-events-{schema_file.full_name}", version,
                    fastavro.parse_schema(schema_file.schema),
                )

    def writer_schema(self, schema_id):
        if schema_id not in self.by_id:
            raise DeserializationError(f"schema id {schema_id} is not registered")
        return self.by_id[schema_id]

    def id_of(self, full_name, version):
        return next(i for i, w in self.by_id.items() if w.full_name == full_name and w.version == version)


@pytest.fixture(scope="module")
def setup():
    catalog = load_catalog(SCHEMA_DIR)
    registry = FakeRegistry(catalog)
    return Decoder(registry, catalog), registry


def encode(registry, full_name, version, record) -> bytes:
    writer = registry.by_id[registry.id_of(full_name, version)]
    buf = io.BytesIO()
    buf.write(struct.pack(">bI", 0, writer.schema_id))
    fastavro.schemaless_writer(buf, writer.parsed, record)
    return buf.getvalue()


def received_record(**extra):
    return {"event_id": str(uuid.uuid4()), "timestamp": NOW, "product_id": "SKU-1", "zone_id": "Z", "quantity": 5, **extra}


def test_v1_event_is_read_with_v2_reader_schema_and_supplier_is_null(setup):
    decoder, registry = setup
    decoded = decoder.decode(encode(registry, "warehouse.events.ProductReceived", 1, received_record()))
    assert decoded.schema_version == 1
    assert decoded.data["supplier_id"] is None  # значение по умолчанию из схемы чтения v2
    event = parse_event(decoded, NOW, SKEW)
    assert isinstance(event, ProductReceived) and event.supplier_id is None and event.meta.schema_version == 1


def test_v2_event_keeps_supplier(setup):
    decoder, registry = setup
    decoded = decoder.decode(
        encode(registry, "warehouse.events.ProductReceived", 2, received_record(supplier_id="SUP-001"))
    )
    event = parse_event(decoded, NOW, SKEW)
    assert decoded.schema_version == 2 and event.supplier_id == "SUP-001"


def test_unknown_newer_version_uses_latest_parser():
    data = received_record(supplier_id="SUP-9")
    data["event_id"] = uuid.UUID(data["event_id"])
    event = parse_event(DecodedEvent("PRODUCT_RECEIVED", 999, 3, "s", data), NOW, SKEW)
    assert event.supplier_id == "SUP-9"


@pytest.mark.parametrize(
    "overrides, field",
    [
        ({"quantity": -5}, "quantity"),
        ({"quantity": 0}, "quantity"),
        ({"product_id": ""}, "product_id"),
        ({"zone_id": " Z "}, "zone_id"),
        ({"event_id": "not-a-uuid"}, "event_id"),
        ({"timestamp": NOW + timedelta(days=2)}, "timestamp"),
    ],
)
def test_validation_errors(overrides, field):
    data = {**received_record(), **overrides}
    with pytest.raises(ValidationError) as exc:
        parse_event(DecodedEvent("PRODUCT_RECEIVED", 1, 1, "s", data), NOW, SKEW)
    assert exc.value.code == "VALIDATION_ERROR" and exc.value.details["field"] == field


def test_negative_quantity_message_matches_assignment():
    data = received_record(quantity=-5)
    with pytest.raises(ValidationError, match=r"Invalid quantity: -5 \(must be positive\)"):
        parse_event(DecodedEvent("PRODUCT_SHIPPED", 1, 1, "s", {**data, "order_id": None}), NOW, SKEW)


def test_move_to_same_zone_is_invalid():
    data = {"event_id": uuid.uuid4(), "timestamp": NOW, "product_id": "P", "from_zone_id": "Z", "to_zone_id": "Z", "quantity": 1}
    with pytest.raises(ValidationError):
        parse_event(DecodedEvent("PRODUCT_MOVED", 1, 1, "s", data), NOW, SKEW)


@pytest.mark.parametrize(
    "value, code",
    [
        (b"", "DESERIALIZATION_ERROR"),
        (b"not avro at all", "DESERIALIZATION_ERROR"),
        (struct.pack(">bI", 0, 987654) + b"\x00", "DESERIALIZATION_ERROR"),
        (struct.pack(">bI", 0, 101) + b"\xff", "DESERIALIZATION_ERROR"),
    ],
)
def test_undecodable_messages(setup, value, code):
    decoder, _ = setup
    with pytest.raises(DeserializationError) as exc:
        decoder.decode(value)
    assert exc.value.code == code


def test_trailing_bytes_are_rejected(setup):
    decoder, registry = setup
    value = encode(registry, "warehouse.events.ProductReceived", 1, received_record()) + b"\x00\x01"
    with pytest.raises(DeserializationError, match="trailing bytes"):
        decoder.decode(value)


def test_batch_is_logged_and_covers_all_tables(monkeypatch):
    """Пункт 5: одно событие — один LOGGED batch со всеми денормализованными таблицами."""
    from cassandra import ConsistencyLevel
    from cassandra.query import BatchType

    from app import processor, repository
    from app.events import EventMeta, ProductMoved

    class RecordingBatch:
        def __init__(self, batch_type, consistency_level):
            self.batch_type, self.consistency_level, self.added = batch_type, consistency_level, []

        def add(self, statement, parameters):
            self.added.append(statement)

    monkeypatch.setattr(repository, "BatchStatement", RecordingBatch)
    repo = object.__new__(repository.CassandraRepository)
    repo.write_cl = ConsistencyLevel.QUORUM
    for name in ("_upd_row", "_upd_by_product", "_upd_product_totals", "_upd_by_zone", "_upd_zone_totals",
                 "_ins_order", "_ins_history", "_ins_processed"):
        setattr(repo, name, name)

    meta = EventMeta(uuid.uuid4(), "PRODUCT_MOVED", NOW, 1)
    snapshot = processor.Snapshot({("P", "A"): processor.InventoryRow("P", "A", available=10)}, {}, {}, {})
    plan = processor.apply(ProductMoved(meta, "P", "A", "B", 4), snapshot)
    batch = repo.build_batch(plan, meta, partition=0, offset=1)

    assert batch.batch_type == BatchType.LOGGED
    assert batch.consistency_level == ConsistencyLevel.QUORUM
    used = batch.added
    assert used.count("_upd_row") == 2 and used.count("_upd_by_product") == 2 and used.count("_upd_by_zone") == 2
    assert used.count("_upd_product_totals") == 1 and used.count("_upd_zone_totals") == 2
    assert used.count("_ins_history") == 2 and used.count("_ins_processed") == 1 and "_ins_order" not in used
