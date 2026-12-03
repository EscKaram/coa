"""П. 2: таблицы под запросы — ключи партиционирования и кластеризации, static-колонки, запросы из задания."""

import pytest

from conftest import KEYSPACE, cql, publish_and_wait, uid

# Таблица → {колонка: вид} для ключевых колонок (partition_key, clustering, static).
EXPECTED_KEYS = {
    "inventory_by_product_zone": {"product_id": "partition_key", "zone_id": "partition_key"},
    "inventory_by_product": {
        "product_id": "partition_key", "zone_id": "clustering", "total_available": "static", "total_reserved": "static",
    },
    "inventory_by_zone": {
        "zone_id": "partition_key", "product_id": "clustering", "total_available": "static", "total_reserved": "static",
    },
    "event_history_by_product": {
        "product_id": "partition_key", "event_ts": "clustering", "event_id": "clustering", "zone_id": "clustering",
    },
    "processed_events": {"event_id": "partition_key"},
    "orders": {"order_id": "partition_key"},
    "zones": {"zone_id": "partition_key"},
}


@pytest.mark.parametrize("table", sorted(EXPECTED_KEYS))
def test_table_keys(table):
    rows = cql(
        "SELECT column_name, kind, position FROM system_schema.columns WHERE keyspace_name = %s AND table_name = %s",
        (KEYSPACE, table),
    )
    kinds = {r.column_name: r.kind for r in rows}
    for column, kind in EXPECTED_KEYS[table].items():
        assert kinds.get(column) == kind, (table, column, kinds.get(column))
    partition_keys = [r.column_name for r in sorted(rows, key=lambda r: r.position) if r.kind == "partition_key"]
    expected_pk = [c for c, k in EXPECTED_KEYS[table].items() if k == "partition_key"]
    assert partition_keys == expected_pk


def test_history_is_newest_first():
    rows = cql(
        "SELECT clustering_order FROM system_schema.columns "
        "WHERE keyspace_name = %s AND table_name = 'event_history_by_product' AND column_name = 'event_ts'",
        (KEYSPACE,),
    )
    assert rows[0].clustering_order == "desc"


def test_assignment_queries():
    product, zone_a, zone_b = uid("IT-P2"), uid("IT-ZA"), uid("IT-ZB")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": product, "zone_id": zone_a, "quantity": 5})
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": product, "zone_id": zone_b, "quantity": 3})

    one = cql("SELECT * FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s", (product, zone_a))
    assert [r.available_quantity for r in one] == [5]
    by_product = cql("SELECT * FROM inventory_by_product WHERE product_id = %s", (product,))
    assert [(r.zone_id, r.available_quantity) for r in by_product] == sorted([(zone_a, 5), (zone_b, 3)])
    assert {r.total_available for r in by_product} == {8}
    by_zone = cql("SELECT * FROM inventory_by_zone WHERE zone_id = %s", (zone_b,))
    assert [(r.product_id, r.available_quantity) for r in by_zone] == [(product, 3)]
    assert [r.event_type for r in cql("SELECT * FROM event_history_by_product WHERE product_id = %s", (product,))] == [
        "PRODUCT_RECEIVED", "PRODUCT_RECEIVED"
    ]
