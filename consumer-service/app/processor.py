"""Применение события к состоянию склада: чистая функция без ввода-вывода.

apply(event, snapshot) получает событие и прочитанное из Cassandra текущее состояние затронутых строк и
возвращает план записи: новые абсолютные значения строк остатков, итогов по товару и зоне, заказа и записи
истории. Одно и то же событие на одном и том же состоянии всегда даёт один и тот же план (пункт 3), и план
содержит абсолютные значения, а не приращения, поэтому его повторная запись ничего не меняет.

Порядок проверок:
1. Уже применено (пункт 4, вторая линия защиты): какая-то затронутая строка хранит last_event_id этого
   события. Значит, logged batch с этим событием уже записан в batchlog и будет применён целиком, даже если
   отметка в processed_events ещё не видна.
2. Устарело (пункт 6): время события раньше last_event_ts хотя бы одной затронутой строки (остатка или
   заказа). Событие не применяется целиком — частичное применение нарушило бы согласованность (например,
   перемещение уменьшило бы одну зону и не увеличило другую). События с равным временем применяются.
3. Бизнес-правила (пункт 7): нехватка остатка или резерва, вместимость зоны, состояние заказа.
   Нарушение — DomainError, событие уходит в DLQ, состояние не меняется.
"""

import uuid
from dataclasses import dataclass, field, replace
from datetime import datetime

from .errors import DomainError
from .events import (
    InventoryCounted,
    OrderCompleted,
    OrderCreated,
    OrderItem,
    ProductMoved,
    ProductReceived,
    ProductReleased,
    ProductReserved,
    ProductShipped,
    WarehouseEvent,
)

APPLIED = "APPLIED"
IGNORED_STALE = "IGNORED_STALE"
DUPLICATE = "DUPLICATE"

ORDER_CREATED = "CREATED"
ORDER_COMPLETED = "COMPLETED"

RowKey = tuple[str, str]  # (product_id, zone_id)


@dataclass(frozen=True)
class InventoryRow:
    product_id: str
    zone_id: str
    available: int = 0
    reserved: int = 0
    version: int = 0
    last_event_id: uuid.UUID | None = None
    last_event_type: str | None = None
    last_event_ts: datetime | None = None


@dataclass(frozen=True)
class Totals:
    available: int = 0
    reserved: int = 0

    @property
    def occupied(self) -> int:
        return self.available + self.reserved


@dataclass(frozen=True)
class OrderState:
    order_id: str
    status: str
    items: tuple[OrderItem, ...]
    created_at: datetime | None
    completed_at: datetime | None
    last_event_id: uuid.UUID | None
    last_event_ts: datetime | None


@dataclass(frozen=True)
class StateKeys:
    rows: tuple[RowKey, ...]
    products: tuple[str, ...]
    zones: tuple[str, ...]


@dataclass
class Snapshot:
    rows: dict[RowKey, InventoryRow]
    product_totals: dict[str, Totals]
    zone_totals: dict[str, Totals]
    zone_capacity: dict[str, int]
    order: OrderState | None = None

    def row(self, key: RowKey) -> InventoryRow:
        return self.rows.get(key) or InventoryRow(*key)


@dataclass(frozen=True)
class HistoryEntry:
    product_id: str
    zone_id: str
    available_delta: int
    reserved_delta: int
    available_after: int
    reserved_after: int
    counterpart_zone_id: str | None = None
    order_id: str | None = None
    supplier_id: str | None = None


@dataclass
class Plan:
    outcome: str
    rows: list[InventoryRow] = field(default_factory=list)
    product_totals: dict[str, Totals] = field(default_factory=dict)
    zone_totals: dict[str, Totals] = field(default_factory=dict)
    order: OrderState | None = None
    history: list[HistoryEntry] = field(default_factory=list)
    reason: str | None = None


# ---------- какие данные нужны событию ----------


def order_id_of(event: WarehouseEvent) -> str | None:
    return event.order_id if isinstance(event, (OrderCreated, OrderCompleted)) else None


def state_keys(event: WarehouseEvent, order: OrderState | None) -> StateKeys:
    """Строки остатков, которые затрагивает событие. Для ORDER_COMPLETED — позиции сохранённого заказа."""
    if isinstance(event, ProductMoved):
        rows = [(event.product_id, event.from_zone_id), (event.product_id, event.to_zone_id)]
    elif isinstance(event, OrderCreated):
        rows = [(i.product_id, i.zone_id) for i in event.items]
    elif isinstance(event, OrderCompleted):
        if order is None:
            raise DomainError("ORDER_NOT_FOUND", f"Order {event.order_id} does not exist", {"order_id": event.order_id})
        rows = [(i.product_id, i.zone_id) for i in order.items]
    else:
        rows = [(event.product_id, event.zone_id)]
    rows = list(dict.fromkeys(rows))
    return StateKeys(
        rows=tuple(rows),
        products=tuple(dict.fromkeys(p for p, _ in rows)),
        zones=tuple(dict.fromkeys(z for _, z in rows)),
    )


# ---------- применение ----------


class _Draft:
    """Изменяемая копия затронутых строк на время применения события."""

    def __init__(self, keys: StateKeys, snapshot: Snapshot):
        self.snapshot = snapshot
        self.before = {key: snapshot.row(key) for key in keys.rows}
        self.values = {key: [row.available, row.reserved] for key, row in self.before.items()}

    def available(self, key: RowKey) -> int:
        return self.values[key][0]

    def reserved(self, key: RowKey) -> int:
        return self.values[key][1]

    def change(self, key: RowKey, available_delta: int = 0, reserved_delta: int = 0) -> None:
        self.values[key][0] += available_delta
        self.values[key][1] += reserved_delta


def apply(event: WarehouseEvent, snapshot: Snapshot) -> Plan:
    keys = state_keys(event, snapshot.order)
    meta = event.meta
    order = snapshot.order

    # 1. Уже применено.
    touched_ids = [snapshot.row(key).last_event_id for key in keys.rows]
    if order is not None:
        touched_ids.append(order.last_event_id)
    if meta.event_id in touched_ids:
        return Plan(DUPLICATE, reason="state already contains this event")

    if isinstance(event, OrderCreated) and order is not None:
        raise DomainError(
            "ORDER_ALREADY_EXISTS",
            f"Order {event.order_id} already exists with status {order.status}",
            {"order_id": event.order_id, "status": order.status},
        )

    # 2. Устарело.
    newer = [
        f"{p}/{z} last_event_ts={row.last_event_ts.isoformat()}"
        for (p, z) in keys.rows
        if (row := snapshot.row((p, z))).last_event_ts is not None and meta.timestamp < row.last_event_ts
    ]
    if isinstance(event, OrderCompleted) and order.last_event_ts is not None and meta.timestamp < order.last_event_ts:
        newer.append(f"order {order.order_id} last_event_ts={order.last_event_ts.isoformat()}")
    if newer:
        return _stale_plan(event, keys, snapshot, f"event timestamp {meta.timestamp.isoformat()} is older than " + ", ".join(newer))

    # 3. Бизнес-правила.
    draft = _Draft(keys, snapshot)
    new_order: OrderState | None = None
    counterpart: dict[RowKey, str] = {}

    if isinstance(event, ProductReceived):
        draft.change((event.product_id, event.zone_id), available_delta=event.quantity)
    elif isinstance(event, ProductShipped):
        key = (event.product_id, event.zone_id)
        _require_available(draft, key, event.quantity)
        draft.change(key, available_delta=-event.quantity)
    elif isinstance(event, ProductMoved):
        source, target = (event.product_id, event.from_zone_id), (event.product_id, event.to_zone_id)
        _require_available(draft, source, event.quantity)
        draft.change(source, available_delta=-event.quantity)
        draft.change(target, available_delta=event.quantity)
        counterpart = {source: event.to_zone_id, target: event.from_zone_id}
    elif isinstance(event, ProductReserved):
        key = (event.product_id, event.zone_id)
        _require_available(draft, key, event.quantity)
        draft.change(key, available_delta=-event.quantity, reserved_delta=event.quantity)
    elif isinstance(event, ProductReleased):
        key = (event.product_id, event.zone_id)
        _require_reserved(draft, key, event.quantity)
        draft.change(key, available_delta=event.quantity, reserved_delta=-event.quantity)
    elif isinstance(event, InventoryCounted):
        key = (event.product_id, event.zone_id)
        draft.change(key, available_delta=event.counted_quantity - draft.available(key))
    elif isinstance(event, OrderCreated):
        for item in event.items:
            key = (item.product_id, item.zone_id)
            _require_available(draft, key, item.quantity, order_id=event.order_id)
            draft.change(key, available_delta=-item.quantity, reserved_delta=item.quantity)
        new_order = OrderState(
            order_id=event.order_id,
            status=ORDER_CREATED,
            items=event.items,
            created_at=meta.timestamp,
            completed_at=None,
            last_event_id=meta.event_id,
            last_event_ts=meta.timestamp,
        )
    elif isinstance(event, OrderCompleted):
        if order.status != ORDER_CREATED:
            raise DomainError(
                "ORDER_STATE_CONFLICT",
                f"Order {order.order_id} cannot be completed from status {order.status}",
                {"order_id": order.order_id, "status": order.status},
            )
        for item in order.items:
            key = (item.product_id, item.zone_id)
            _require_reserved(draft, key, item.quantity, order_id=order.order_id)
            draft.change(key, reserved_delta=-item.quantity)
        new_order = replace(
            order, status=ORDER_COMPLETED, completed_at=meta.timestamp, last_event_id=meta.event_id, last_event_ts=meta.timestamp
        )
    else:  # pragma: no cover — все типы перечислены выше
        raise TypeError(f"unsupported event {type(event).__name__}")

    return _applied_plan(event, keys, draft, new_order, counterpart)


def _require_available(draft: _Draft, key: RowKey, quantity: int, order_id: str | None = None) -> None:
    if draft.available(key) < quantity:
        raise DomainError(
            "INSUFFICIENT_STOCK",
            f"Insufficient available quantity of {key[0]} in {key[1]}: requested {quantity}, available {draft.available(key)}",
            {"product_id": key[0], "zone_id": key[1], "requested": quantity, "available": draft.available(key), "order_id": order_id},
        )


def _require_reserved(draft: _Draft, key: RowKey, quantity: int, order_id: str | None = None) -> None:
    if draft.reserved(key) < quantity:
        raise DomainError(
            "INSUFFICIENT_RESERVED",
            f"Insufficient reserved quantity of {key[0]} in {key[1]}: requested {quantity}, reserved {draft.reserved(key)}",
            {"product_id": key[0], "zone_id": key[1], "requested": quantity, "reserved": draft.reserved(key), "order_id": order_id},
        )


def _applied_plan(
    event: WarehouseEvent,
    keys: StateKeys,
    draft: _Draft,
    new_order: OrderState | None,
    counterpart: dict[RowKey, str],
) -> Plan:
    meta = event.meta
    snapshot = draft.snapshot
    product_totals = {p: snapshot.product_totals.get(p, Totals()) for p in keys.products}
    zone_totals = {z: snapshot.zone_totals.get(z, Totals()) for z in keys.zones}
    plan = Plan(APPLIED)

    for key in keys.rows:
        product_id, zone_id = key
        before = draft.before[key]
        available, reserved = draft.values[key]
        d_available, d_reserved = available - before.available, reserved - before.reserved
        product_totals[product_id] = _add(product_totals[product_id], d_available, d_reserved)
        zone_totals[zone_id] = _add(zone_totals[zone_id], d_available, d_reserved)
        plan.rows.append(
            replace(
                before,
                available=available,
                reserved=reserved,
                version=before.version + 1,
                last_event_id=meta.event_id,
                last_event_type=meta.event_type,
                last_event_ts=meta.timestamp,
            )
        )
        plan.history.append(
            HistoryEntry(
                product_id=product_id,
                zone_id=zone_id,
                available_delta=d_available,
                reserved_delta=d_reserved,
                available_after=available,
                reserved_after=reserved,
                counterpart_zone_id=counterpart.get(key),
                order_id=_order_reference(event),
                supplier_id=event.supplier_id if isinstance(event, ProductReceived) else None,
            )
        )

    for zone_id, totals in zone_totals.items():
        capacity = snapshot.zone_capacity.get(zone_id)
        before = snapshot.zone_totals.get(zone_id, Totals())
        if capacity is not None and totals.occupied > capacity and totals.occupied > before.occupied:
            raise DomainError(
                "CAPACITY_EXCEEDED",
                f"Zone {zone_id} capacity {capacity} exceeded: occupancy would be {totals.occupied}",
                {"zone_id": zone_id, "capacity": capacity, "occupancy_before": before.occupied, "occupancy_after": totals.occupied},
            )

    plan.product_totals = product_totals
    plan.zone_totals = zone_totals
    plan.order = new_order
    return plan


def _stale_plan(event: WarehouseEvent, keys: StateKeys, snapshot: Snapshot, reason: str) -> Plan:
    """Устаревшее событие: состояние не меняется, в историю пишется строка с нулевыми изменениями."""
    plan = Plan(IGNORED_STALE, reason=reason)
    for key in keys.rows:
        row = snapshot.row(key)
        plan.history.append(
            HistoryEntry(
                product_id=key[0],
                zone_id=key[1],
                available_delta=0,
                reserved_delta=0,
                available_after=row.available,
                reserved_after=row.reserved,
                order_id=_order_reference(event),
                supplier_id=event.supplier_id if isinstance(event, ProductReceived) else None,
            )
        )
    return plan


def _order_reference(event: WarehouseEvent) -> str | None:
    return getattr(event, "order_id", None)


def _add(totals: Totals, d_available: int, d_reserved: int) -> Totals:
    return Totals(totals.available + d_available, totals.reserved + d_reserved)
