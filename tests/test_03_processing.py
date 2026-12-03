"""П. 3, сценарий 1: базовый цикл склада — каждое событие меняет состояние в Cassandra."""

from conftest import (
    cql,
    history,
    inventory_row,
    product_rows,
    publish_and_wait,
    uid,
)


def test_scenario_1_basic_warehouse_cycle():
    sku, zone_a, zone_b, order_id = uid("IT-SKU-001"), uid("IT-ZONE-A"), uid("IT-ZONE-B"), uid("IT-ORD")

    def state(zone):
        row = inventory_row(sku, zone)
        return row.available_quantity, row.reserved_quantity

    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone_a, "quantity": 100})
    assert state(zone_a) == (100, 0)
    assert {r.total_available for r in product_rows(sku)} == {100}

    publish_and_wait({"event_type": "PRODUCT_RESERVED", "product_id": sku, "zone_id": zone_a, "quantity": 30})
    assert state(zone_a) == (70, 30)

    publish_and_wait(
        {"event_type": "PRODUCT_MOVED", "product_id": sku, "from_zone_id": zone_a, "to_zone_id": zone_b, "quantity": 20}
    )
    assert state(zone_a) == (50, 30) and state(zone_b) == (20, 0)

    publish_and_wait({"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone_a, "quantity": 10})
    assert state(zone_a) == (40, 30)

    publish_and_wait(
        {"event_type": "ORDER_CREATED", "order_id": order_id,
         "items": [{"product_id": sku, "zone_id": zone_a, "quantity": 15}]}
    )
    assert state(zone_a) == (25, 45)  # reserved +15
    order = cql("SELECT * FROM orders WHERE order_id = %s", (order_id,))[0]
    assert order.status == "CREATED" and [(i.product_id, i.quantity) for i in order.items] == [(sku, 15)]

    publish_and_wait({"event_type": "ORDER_COMPLETED", "order_id": order_id})
    assert state(zone_a) == (25, 30)  # reserved −15, available не меняется
    order = cql("SELECT * FROM orders WHERE order_id = %s", (order_id,))[0]
    assert order.status == "COMPLETED" and order.completed_at is not None

    totals = {(r.total_available, r.total_reserved) for r in product_rows(sku)}
    assert totals == {(45, 30)}
    assert [h.event_type for h in history(sku)] == [
        "ORDER_COMPLETED", "ORDER_CREATED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_MOVED",
        "PRODUCT_RESERVED", "PRODUCT_RECEIVED",
    ]


def test_inventory_count_sets_available_quantity():
    sku, zone = uid("IT-SKU"), uid("IT-Z")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 40})
    publish_and_wait({"event_type": "PRODUCT_RESERVED", "product_id": sku, "zone_id": zone, "quantity": 10})
    publish_and_wait({"event_type": "PRODUCT_RELEASED", "product_id": sku, "zone_id": zone, "quantity": 4})
    assert (inventory_row(sku, zone).available_quantity, inventory_row(sku, zone).reserved_quantity) == (34, 6)
    publish_and_wait({"event_type": "INVENTORY_COUNTED", "product_id": sku, "zone_id": zone, "counted_quantity": 31})
    row = inventory_row(sku, zone)
    assert (row.available_quantity, row.reserved_quantity, row.version) == (31, 6, 4)
    assert history(sku)[0].available_delta == -3
