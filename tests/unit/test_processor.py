"""Модульные тесты логики обработки (consumer-service/app/processor.py): без Kafka и Cassandra."""

import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app import processor
from app.errors import DomainError
from app.events import (
    EventMeta,
    InventoryCounted,
    OrderCompleted,
    OrderCreated,
    OrderItem,
    ProductMoved,
    ProductReceived,
    ProductReleased,
    ProductReserved,
    ProductShipped,
)
from app.processor import InventoryRow, OrderState, Snapshot, Totals

T0 = datetime(2026, 4, 1, 12, 0, tzinfo=timezone.utc)


def meta(event_type: str, minutes: float = 0, event_id: uuid.UUID | None = None) -> EventMeta:
    return EventMeta(event_id or uuid.uuid4(), event_type, T0 + timedelta(minutes=minutes), 1)


def received(qty: int, zone: str = "Z-A", minutes: float = 0, product: str = "P", supplier: str | None = None):
    return ProductReceived(meta("PRODUCT_RECEIVED", minutes), product, zone, qty, supplier)


class State:
    """Состояние в памяти: применяет планы так же, как их записал бы batch в Cassandra."""

    def __init__(self, capacity: dict[str, int] | None = None):
        self.rows: dict[tuple[str, str], InventoryRow] = {}
        self.products: dict[str, Totals] = {}
        self.zones: dict[str, Totals] = {}
        self.orders: dict[str, OrderState] = {}
        self.capacity = capacity or {}

    def snapshot(self, event) -> Snapshot:
        order = self.orders.get(processor.order_id_of(event)) if processor.order_id_of(event) else None
        keys = processor.state_keys(event, order)
        return Snapshot(
            rows={k: self.rows[k] for k in keys.rows if k in self.rows},
            product_totals={p: self.products[p] for p in keys.products if p in self.products},
            zone_totals={z: self.zones[z] for z in keys.zones if z in self.zones},
            zone_capacity=self.capacity,
            order=order,
        )

    def apply(self, event) -> processor.Plan:
        plan = processor.apply(event, self.snapshot(event))
        if plan.outcome == processor.APPLIED:
            for row in plan.rows:
                self.rows[(row.product_id, row.zone_id)] = row
            self.products.update(plan.product_totals)
            self.zones.update(plan.zone_totals)
            if plan.order is not None:
                self.orders[plan.order.order_id] = plan.order
        return plan

    def available(self, product: str, zone: str) -> int:
        return self.rows[(product, zone)].available

    def reserved(self, product: str, zone: str) -> int:
        return self.rows[(product, zone)].reserved

    def assert_consistent(self) -> None:
        for product, totals in self.products.items():
            rows = [r for (p, _), r in self.rows.items() if p == product]
            assert totals == Totals(sum(r.available for r in rows), sum(r.reserved for r in rows))
        for zone, totals in self.zones.items():
            rows = [r for (_, z), r in self.rows.items() if z == zone]
            assert totals == Totals(sum(r.available for r in rows), sum(r.reserved for r in rows))


def test_scenario_1_basic_cycle():
    s = State()
    s.apply(received(100, minutes=0))
    assert s.available("P", "Z-A") == 100 and s.products["P"] == Totals(100, 0)
    s.apply(ProductReserved(meta("PRODUCT_RESERVED", 1), "P", "Z-A", 30, None))
    assert (s.available("P", "Z-A"), s.reserved("P", "Z-A")) == (70, 30)
    s.apply(ProductMoved(meta("PRODUCT_MOVED", 2), "P", "Z-A", "Z-B", 20))
    assert (s.available("P", "Z-A"), s.available("P", "Z-B")) == (50, 20)
    s.apply(ProductShipped(meta("PRODUCT_SHIPPED", 3), "P", "Z-A", 10, None))
    assert s.available("P", "Z-A") == 40
    s.apply(OrderCreated(meta("ORDER_CREATED", 4), "O-1", (OrderItem("P", "Z-A", 15),)))
    assert (s.available("P", "Z-A"), s.reserved("P", "Z-A")) == (25, 45)
    assert s.orders["O-1"].status == "CREATED"
    s.apply(OrderCompleted(meta("ORDER_COMPLETED", 5), "O-1"))
    assert (s.available("P", "Z-A"), s.reserved("P", "Z-A")) == (25, 30)
    assert s.orders["O-1"].status == "COMPLETED"
    assert s.products["P"] == Totals(45, 30)
    s.assert_consistent()


def test_release_and_count():
    s = State()
    s.apply(received(50))
    s.apply(ProductReserved(meta("PRODUCT_RESERVED", 1), "P", "Z-A", 20, None))
    s.apply(ProductReleased(meta("PRODUCT_RELEASED", 2), "P", "Z-A", 5, None))
    assert (s.available("P", "Z-A"), s.reserved("P", "Z-A")) == (35, 15)
    plan = s.apply(InventoryCounted(meta("INVENTORY_COUNTED", 3), "P", "Z-A", 33))
    assert (s.available("P", "Z-A"), s.reserved("P", "Z-A")) == (33, 15)
    assert plan.history[0].available_delta == -2
    s.assert_consistent()


def test_same_event_on_same_state_gives_same_plan():
    event = received(7)
    snapshot = Snapshot({}, {}, {}, {})
    first, second = processor.apply(event, snapshot), processor.apply(event, snapshot)
    assert first == second


def test_row_already_containing_event_is_duplicate():
    s = State()
    event = received(10)
    s.apply(event)
    plan = s.apply(event)
    assert plan.outcome == processor.DUPLICATE
    assert s.available("P", "Z-A") == 10


def test_scenario_4_older_event_is_ignored():
    s = State()
    s.apply(received(100, minutes=0))
    s.apply(ProductShipped(meta("PRODUCT_SHIPPED", 5), "P", "Z-A", 20, None))
    plan = s.apply(received(50, minutes=2))
    assert plan.outcome == processor.IGNORED_STALE
    assert "older than" in plan.reason
    assert s.available("P", "Z-A") == 80
    assert [h.available_delta for h in plan.history] == [0]


def test_equal_timestamp_is_not_stale():
    s = State()
    s.apply(received(10, minutes=1))
    assert s.apply(received(5, minutes=1)).outcome == processor.APPLIED
    assert s.available("P", "Z-A") == 15


def test_move_is_ignored_entirely_if_one_zone_is_newer():
    s = State()
    s.apply(received(10, zone="Z-A", minutes=0))
    s.apply(received(10, zone="Z-B", minutes=10))
    plan = s.apply(ProductMoved(meta("PRODUCT_MOVED", 5), "P", "Z-A", "Z-B", 4))
    assert plan.outcome == processor.IGNORED_STALE
    assert (s.available("P", "Z-A"), s.available("P", "Z-B")) == (10, 10)


def test_order_completed_older_than_order_is_ignored():
    s = State()
    s.apply(received(10, minutes=0))
    s.apply(OrderCreated(meta("ORDER_CREATED", 5), "O-1", (OrderItem("P", "Z-A", 3),)))
    plan = s.apply(OrderCompleted(meta("ORDER_COMPLETED", 4), "O-1"))
    assert plan.outcome == processor.IGNORED_STALE
    assert s.orders["O-1"].status == "CREATED"


@pytest.mark.parametrize(
    "event, code",
    [
        (ProductShipped(meta("PRODUCT_SHIPPED", 1), "P", "Z-A", 11, None), "INSUFFICIENT_STOCK"),
        (ProductReserved(meta("PRODUCT_RESERVED", 1), "P", "Z-A", 11, None), "INSUFFICIENT_STOCK"),
        (ProductMoved(meta("PRODUCT_MOVED", 1), "P", "Z-A", "Z-B", 11), "INSUFFICIENT_STOCK"),
        (ProductReleased(meta("PRODUCT_RELEASED", 1), "P", "Z-A", 1, None), "INSUFFICIENT_RESERVED"),
        (OrderCompleted(meta("ORDER_COMPLETED", 1), "missing"), "ORDER_NOT_FOUND"),
        (OrderCreated(meta("ORDER_CREATED", 1), "O-2", (OrderItem("P", "Z-A", 5), OrderItem("P", "Z-A", 6))),
         "INSUFFICIENT_STOCK"),
    ],
)
def test_business_rule_violations(event, code):
    s = State()
    s.apply(received(10))
    with pytest.raises(DomainError) as exc:
        s.apply(event)
    assert exc.value.code == code
    assert s.available("P", "Z-A") == 10


def test_order_lifecycle_conflicts():
    s = State()
    s.apply(received(10))
    s.apply(OrderCreated(meta("ORDER_CREATED", 1), "O-1", (OrderItem("P", "Z-A", 2),)))
    with pytest.raises(DomainError) as exc:
        s.apply(OrderCreated(meta("ORDER_CREATED", 2), "O-1", (OrderItem("P", "Z-A", 2),)))
    assert exc.value.code == "ORDER_ALREADY_EXISTS"
    s.apply(OrderCompleted(meta("ORDER_COMPLETED", 3), "O-1"))
    with pytest.raises(DomainError) as exc:
        s.apply(OrderCompleted(meta("ORDER_COMPLETED", 4), "O-1"))
    assert exc.value.code == "ORDER_STATE_CONFLICT"


def test_capacity_is_checked_only_when_occupancy_grows():
    s = State(capacity={"SMALL": 100})
    s.apply(received(100, zone="SMALL"))
    with pytest.raises(DomainError) as exc:
        s.apply(received(1, zone="SMALL", minutes=1))
    assert exc.value.code == "CAPACITY_EXCEEDED"
    # Резерв и отгрузка не увеличивают занятость зоны.
    s.apply(ProductReserved(meta("PRODUCT_RESERVED", 2), "P", "SMALL", 10, None))
    s.apply(ProductShipped(meta("PRODUCT_SHIPPED", 3), "P", "SMALL", 5, None))
    assert s.zones["SMALL"] == Totals(85, 10)


def test_supplier_id_goes_to_history():
    plan = processor.apply(received(5, supplier="SUP-001"), Snapshot({}, {}, {}, {}))
    assert plan.history[0].supplier_id == "SUP-001"
    plan = processor.apply(received(5), Snapshot({}, {}, {}, {}))
    assert plan.history[0].supplier_id is None


def test_random_sequence_keeps_tables_consistent():
    import random

    rng = random.Random(7)
    s = State()
    zones = ["Z-1", "Z-2", "Z-3"]
    products = ["P1", "P2"]
    minute = 0
    for _ in range(500):
        minute += 1
        p, z = rng.choice(products), rng.choice(zones)
        kind = rng.choice(["recv", "ship", "move", "reserve", "release", "count"])
        def m(event_type: str, minutes: int = minute) -> EventMeta:
            return meta(event_type, minutes)

        events = {
            "recv": ProductReceived(m("PRODUCT_RECEIVED"), p, z, rng.randint(1, 20), None),
            "ship": ProductShipped(m("PRODUCT_SHIPPED"), p, z, rng.randint(1, 20), None),
            "move": ProductMoved(m("PRODUCT_MOVED"), p, z, rng.choice([x for x in zones if x != z]), rng.randint(1, 20)),
            "reserve": ProductReserved(m("PRODUCT_RESERVED"), p, z, rng.randint(1, 20), None),
            "release": ProductReleased(m("PRODUCT_RELEASED"), p, z, rng.randint(1, 20), None),
            "count": InventoryCounted(m("INVENTORY_COUNTED"), p, z, rng.randint(0, 30)),
        }
        try:
            s.apply(events[kind])
        except DomainError:
            pass
        for row in s.rows.values():
            assert row.available >= 0 and row.reserved >= 0
    s.assert_consistent()
