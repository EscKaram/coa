"""П. 6, сценарий 4: событие старше последнего обработанного для строки остатка игнорируется."""

from datetime import datetime, timedelta, timezone

from conftest import history, inventory_row, iso, metric_sum, publish_and_wait, scrape, uid

BASE = (datetime.now(timezone.utc) - timedelta(hours=1)).replace(second=0, microsecond=0)


def at(minutes: int) -> str:
    return iso(BASE + timedelta(minutes=minutes))


def test_scenario_4_older_event_is_ignored():
    sku, zone = uid("IT-SKU-004"), uid("IT-ZONE-A")
    stale_before = metric_sum(scrape(), "events_processed_total", outcome="IGNORED_STALE")

    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 100, "timestamp": at(0)})
    publish_and_wait({"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone, "quantity": 20, "timestamp": at(5)})
    assert inventory_row(sku, zone).available_quantity == 80

    late = publish_and_wait(
        {"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 50, "timestamp": at(2)}
    )
    assert late["outcome"] == "IGNORED_STALE"
    row = inventory_row(sku, zone)
    assert row.available_quantity == 80
    assert row.last_event_type == "PRODUCT_SHIPPED" and row.last_event_ts == (BASE + timedelta(minutes=5)).replace(tzinfo=None)

    ignored = [h for h in history(sku) if h.outcome == "IGNORED_STALE"]
    assert len(ignored) == 1 and ignored[0].available_delta == 0 and ignored[0].available_after == 80
    assert metric_sum(scrape(), "events_processed_total", outcome="IGNORED_STALE") >= stale_before + 1


def test_newer_event_after_ignored_one_is_applied():
    sku, zone = uid("IT-SKU"), uid("IT-Z")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 10, "timestamp": at(10)})
    publish_and_wait({"event_type": "INVENTORY_COUNTED", "product_id": sku, "zone_id": zone, "counted_quantity": 99, "timestamp": at(1)})
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 5, "timestamp": at(11)})
    assert inventory_row(sku, zone).available_quantity == 15


def test_move_is_ignored_as_a_whole_when_target_zone_is_newer():
    sku, zone_a, zone_b = uid("IT-SKU"), uid("IT-ZA"), uid("IT-ZB")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone_a, "quantity": 10, "timestamp": at(0)})
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone_b, "quantity": 10, "timestamp": at(20)})
    moved = publish_and_wait(
        {"event_type": "PRODUCT_MOVED", "product_id": sku, "from_zone_id": zone_a, "to_zone_id": zone_b, "quantity": 3,
         "timestamp": at(15)}
    )
    assert moved["outcome"] == "IGNORED_STALE"
    assert (inventory_row(sku, zone_a).available_quantity, inventory_row(sku, zone_b).available_quantity) == (10, 10)
