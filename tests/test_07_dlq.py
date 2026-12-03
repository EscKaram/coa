"""П. 7, сценарий 5: необрабатываемые события уходят в warehouse-events-dlq, consumer продолжает работу."""

import base64
import struct
from datetime import datetime, timedelta, timezone

import requests

from conftest import (
    CONSUMER_URL,
    inventory_row,
    iso,
    processed_outcome,
    produce_raw,
    publish,
    publish_and_wait,
    uid,
    wait_consumed,
)


def by_event(event_id: str):
    return lambda r: (r.get("original_event") or {}).get("event_id") == event_id


def test_scenario_5_invalid_event_goes_to_dlq_and_consumer_continues(dlq):
    sku, zone = uid("IT-SKU-005"), uid("IT-ZONE-A")
    bad = publish({"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone, "quantity": -5})

    record = dlq.find(by_event(bad["event_id"]))
    assert record["error_code"] == "VALIDATION_ERROR"
    assert record["error_reason"] == "Invalid quantity: -5 (must be positive)"
    assert record["error_details"] == {"field": "quantity", "value": -5}
    original = record["original_event"]
    assert original["event_type"] == "PRODUCT_SHIPPED" and original["quantity"] == -5
    assert original["product_id"] == sku and original["zone_id"] == zone and original["timestamp"]
    assert record["kafka_metadata"]["partition"] == bad["partition"]
    assert record["kafka_metadata"]["offset"] == bad["offset"]
    assert record["kafka_metadata"]["topic"] == "warehouse-events"
    assert datetime.fromisoformat(record["failed_at"].replace("Z", "+00:00")) > datetime.now(timezone.utc) - timedelta(minutes=5)
    assert record["original_message"]["key"] == sku and base64.b64decode(record["original_message"]["value_base64"])
    assert record["_dlq"]["key"] == sku.encode()

    # Consumer жив, offset невалидного события закоммичен, следующее событие обработано.
    wait_consumed(bad["partition"], bad["offset"])
    assert processed_outcome(bad["event_id"]) is None
    assert requests.get(f"{CONSUMER_URL}/health", timeout=5).status_code == 200
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 10})
    assert inventory_row(sku, zone).available_quantity == 10


def test_garbage_bytes_go_to_dlq(dlq):
    raw = b"definitely not avro " + uid("x").encode()
    partition, offset = produce_raw(raw, key=b"garbage")
    record = dlq.find(lambda r: r["kafka_metadata"]["offset"] == offset and r["kafka_metadata"]["partition"] == partition)
    assert record["error_code"] == "DESERIALIZATION_ERROR"
    assert record["original_event"] is None
    assert base64.b64decode(record["original_message"]["value_base64"]) == raw


def test_unknown_schema_id_goes_to_dlq(dlq):
    partition, offset = produce_raw(struct.pack(">bI", 0, 987654) + b"\x02\x04", key=b"unknown-schema")
    record = dlq.find(lambda r: r["kafka_metadata"]["offset"] == offset and r["kafka_metadata"]["partition"] == partition)
    assert record["error_code"] == "DESERIALIZATION_ERROR" and "987654" in record["error_reason"]


def test_business_rule_violations_go_to_dlq(dlq):
    sku, zone, order_id = uid("IT-SKU"), uid("IT-Z"), uid("IT-ORD")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 10})
    cases = [
        ({"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone, "quantity": 11}, "INSUFFICIENT_STOCK"),
        ({"event_type": "PRODUCT_RELEASED", "product_id": sku, "zone_id": zone, "quantity": 1}, "INSUFFICIENT_RESERVED"),
        ({"event_type": "ORDER_COMPLETED", "order_id": uid("IT-NO-ORDER")}, "ORDER_NOT_FOUND"),
        ({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": "ZONE-SMALL", "quantity": 101}, "CAPACITY_EXCEEDED"),
        ({"event_type": "PRODUCT_MOVED", "product_id": sku, "from_zone_id": zone, "to_zone_id": zone, "quantity": 1},
         "VALIDATION_ERROR"),
        ({"event_type": "ORDER_CREATED", "order_id": order_id, "items": []}, "VALIDATION_ERROR"),
        ({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 1,
          "timestamp": iso(datetime.now(timezone.utc) + timedelta(days=3))}, "VALIDATION_ERROR"),
    ]
    for event, code in cases:
        result = publish(event)
        record = dlq.find(by_event(result["event_id"]))
        assert record["error_code"] == code, (event, record["error_reason"])
    assert inventory_row(sku, zone).available_quantity == 10


def test_order_completed_twice_is_a_state_conflict(dlq):
    sku, zone, order_id = uid("IT-SKU"), uid("IT-Z"), uid("IT-ORD")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 10})
    publish_and_wait({"event_type": "ORDER_CREATED", "order_id": order_id,
                      "items": [{"product_id": sku, "zone_id": zone, "quantity": 2}]})
    publish_and_wait({"event_type": "ORDER_COMPLETED", "order_id": order_id})
    second = publish({"event_type": "ORDER_COMPLETED", "order_id": order_id})
    assert dlq.find(by_event(second["event_id"]))["error_code"] == "ORDER_STATE_CONFLICT"
