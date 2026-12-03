"""П. 5, сценарий 3: одно событие согласованно обновляет все денормализованные таблицы."""

import random

from conftest import (
    cql,
    inventory_row,
    product_rows,
    publish,
    publish_and_wait,
    uid,
    wait_consumed,
    zone_rows,
)


def assert_tables_agree(products: list[str], zones: list[str]) -> None:
    for product in products:
        rows = product_rows(product)
        assert rows, product
        totals = {(r.total_available, r.total_reserved) for r in rows}
        assert totals == {(sum(r.available_quantity for r in rows), sum(r.reserved_quantity for r in rows))}
        for r in rows:
            main = inventory_row(product, r.zone_id)
            by_zone = cql(
                "SELECT * FROM inventory_by_zone WHERE zone_id = %s AND product_id = %s", (r.zone_id, product)
            )[0]
            assert (main.available_quantity, main.reserved_quantity) == (r.available_quantity, r.reserved_quantity)
            assert (by_zone.available_quantity, by_zone.reserved_quantity) == (r.available_quantity, r.reserved_quantity)
            assert main.last_event_ts == r.last_event_ts == by_zone.last_event_ts
    for zone in zones:
        rows = zone_rows(zone)
        totals = {(r.total_available, r.total_reserved) for r in rows}
        assert totals == {(sum(r.available_quantity for r in rows), sum(r.reserved_quantity for r in rows))}


def test_scenario_3_received_updates_three_tables():
    sku, zone = uid("IT-SKU-003"), uid("IT-ZONE-A")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 100})

    assert inventory_row(sku, zone).available_quantity == 100
    by_product = product_rows(sku)
    assert [(r.zone_id, r.available_quantity, r.total_available) for r in by_product] == [(zone, 100, 100)]
    by_zone = cql("SELECT * FROM inventory_by_zone WHERE zone_id = %s AND product_id = %s", (zone, sku))
    assert [(r.available_quantity, r.total_available) for r in by_zone] == [(100, 100)]


def test_random_operations_keep_tables_consistent():
    rng = random.Random()
    products = [uid("IT-CP") for _ in range(3)]
    zones = [uid("IT-CZ") for _ in range(3)]
    last = None
    for product in products:
        for zone in zones:
            last = publish({"event_type": "PRODUCT_RECEIVED", "product_id": product, "zone_id": zone, "quantity": 50})
    for _ in range(60):
        product, zone = rng.choice(products), rng.choice(zones)
        qty = rng.randint(1, 10)
        kind = rng.choice(["ship", "move", "reserve", "release", "count", "receive"])
        event = {
            "ship": {"event_type": "PRODUCT_SHIPPED", "zone_id": zone, "quantity": qty},
            "move": {"event_type": "PRODUCT_MOVED", "from_zone_id": zone,
                     "to_zone_id": rng.choice([z for z in zones if z != zone]), "quantity": qty},
            "reserve": {"event_type": "PRODUCT_RESERVED", "zone_id": zone, "quantity": qty},
            "release": {"event_type": "PRODUCT_RELEASED", "zone_id": zone, "quantity": qty},
            "count": {"event_type": "INVENTORY_COUNTED", "zone_id": zone, "counted_quantity": rng.randint(0, 60)},
            "receive": {"event_type": "PRODUCT_RECEIVED", "zone_id": zone, "quantity": qty},
        }[kind]
        last = publish({"product_id": product, **event})
    # События одного товара лежат в одной партиции по порядку: последнее событие каждого товара обработано —
    # значит, обработаны и все предыдущие.
    wait_consumed(last["partition"], last["offset"], timeout=60)
    for product in products:
        result = publish({"event_type": "PRODUCT_RECEIVED", "product_id": product, "zone_id": zones[0], "quantity": 1})
        wait_consumed(result["partition"], result["offset"], timeout=60)
    assert_tables_agree(products, zones)
