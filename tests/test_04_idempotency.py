"""П. 4, сценарий 2: повтор события с тем же event_id не меняет состояние."""

import uuid

from conftest import (
    history,
    inventory_row,
    metric_sum,
    processed_outcome,
    produce_raw,
    publish,
    publish_and_wait,
    read_message,
    scrape,
    uid,
    wait_consumed,
)


def test_scenario_2_same_event_id_twice():
    sku, zone, event_id = uid("IT-SKU-002"), uid("IT-ZONE-A"), str(uuid.uuid4())
    event = {"event_id": event_id, "event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 50}
    duplicates_before = metric_sum(scrape(), "events_processed_total", outcome="DUPLICATE")

    publish_and_wait(event)
    assert inventory_row(sku, zone).available_quantity == 50

    second = publish(event)
    wait_consumed(second["partition"], second["offset"])
    assert inventory_row(sku, zone).available_quantity == 50  # не 100
    assert len(history(sku)) == 1
    assert processed_outcome(event_id) == "APPLIED"
    assert metric_sum(scrape(), "events_processed_total", outcome="DUPLICATE") >= duplicates_before + 1


def test_kafka_redelivery_of_identical_bytes_is_ignored():
    """At-least-once: то же сообщение (байт в байт) ещё раз в топике — как повторная доставка после сбоя."""
    sku, zone = uid("IT-SKU"), uid("IT-Z")
    first = publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 9})
    original = read_message(first["partition"], first["offset"])
    partition, offset = produce_raw(original.value(), original.key())
    wait_consumed(partition, offset)
    row = inventory_row(sku, zone)
    assert (row.available_quantity, row.version) == (9, 1)


def test_duplicate_order_events_do_not_reserve_twice():
    sku, zone, order_id, event_id = uid("IT-SKU"), uid("IT-Z"), uid("IT-ORD"), str(uuid.uuid4())
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 10})
    order = {"event_id": event_id, "event_type": "ORDER_CREATED", "order_id": order_id,
             "items": [{"product_id": sku, "zone_id": zone, "quantity": 4}]}
    publish_and_wait(order)
    again = publish(order)
    wait_consumed(again["partition"], again["offset"])
    row = inventory_row(sku, zone)
    assert (row.available_quantity, row.reserved_quantity) == (6, 4)
