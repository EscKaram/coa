"""Генератор складских операций: фоновый поток, GENERATOR_RATE событий в секунду (по умолчанию 5).

Нужен, чтобы на дашборде был живой поток и чтобы consumer lag рос, когда consumer остановлен (сценарий 7).
Генератор работает со своими товарами и зонами (префикс GEN-) и не трогает данные сценариев и тестов.

Генератор помнит, сколько товара он сам принял, зарезервировал и отгрузил, и порождает только допустимые
операции, поэтому в DLQ от него ничего не попадает. Товарные события и события заказов разведены по разным
товарам: товары GEN-ORD-* меняются только событиями заказов (после однократной приёмки при старте), а
GEN-SKU-* — только товарными событиями. Иначе после долгой остановки consumer, когда он читает накопленные
партиции в произвольном чередовании, событие заказа и товарное событие одного товара могли бы
обработаться не в том порядке, в котором генератор их отправил (они в разных партициях).

После перезапуска WMS генератор начинает с пустой памяти: товар, принятый раньше, остаётся в Cassandra,
генератор его просто не использует.
"""

import logging
import random
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone
from typing import Any

from .publisher import EventPublisher, PublishError, SchemaValidationError

logger = logging.getLogger("wms.generator")

PRODUCT_SKUS = [f"GEN-SKU-{i:03d}" for i in range(1, 21)]
PRODUCT_ZONES = ["GEN-ZONE-1", "GEN-ZONE-2", "GEN-ZONE-3", "GEN-ZONE-4"]
ORDER_SKUS = [f"GEN-ORD-{i:02d}" for i in range(1, 6)]
ORDER_ZONE = "GEN-ZONE-ORDERS"
ORDER_STOCK = 1_000_000
SUPPLIERS = ["SUP-ACME", "SUP-GLOBEX", "SUP-INITECH"]

# Доли операций; невозможная в текущем состоянии операция заменяется приёмкой.
WEIGHTS = {
    "PRODUCT_RECEIVED": 28,
    "PRODUCT_SHIPPED": 16,
    "PRODUCT_MOVED": 10,
    "PRODUCT_RESERVED": 10,
    "PRODUCT_RELEASED": 7,
    "INVENTORY_COUNTED": 4,
    "ORDER_CREATED": 15,
    "ORDER_COMPLETED": 10,
}


class Generator:
    def __init__(self, publisher: EventPublisher, rate: float, seed: int):
        self._publisher = publisher
        self.rate = rate
        self._rng = random.Random(seed)
        self._stock: dict[tuple[str, str], list[int]] = {}  # (sku, zone) → [available, reserved]
        self._reservations: deque[tuple[str, str, int]] = deque()
        self._open_orders: deque[tuple[str, float]] = deque()
        self._order_items: dict[str, list[dict[str, Any]]] = {}
        self._order_stock_ready = False
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self.sent = 0
        self.failed = 0

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> None:
        if self.running:
            return
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="generator", daemon=True)
        self._thread.start()
        logger.info("generator started", extra={"rate_per_second": self.rate})

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        logger.info("generator stopped", extra={"sent": self.sent, "failed": self.failed})

    def status(self) -> dict[str, Any]:
        return {"running": self.running, "rate_per_second": self.rate, "sent": self.sent, "failed": self.failed}

    # ---------- цикл ----------

    def _run(self) -> None:
        interval = 1.0 / self.rate if self.rate > 0 else 1.0
        next_at = time.monotonic()
        while not self._stop.is_set():
            try:
                if not self._order_stock_ready:
                    self._receive_order_stock()
                else:
                    self._send(*self._next_event())
            except (PublishError, SchemaValidationError) as exc:
                self.failed += 1
                logger.warning("generator publish failed", extra={"error": str(exc)})
                self._stop.wait(1.0)
            next_at += interval
            self._stop.wait(max(0.0, next_at - time.monotonic()))
            next_at = max(next_at, time.monotonic() - interval)

    def _send(self, event_type: str, fields: dict[str, Any], schema_version: int | None = None) -> None:
        record = {"event_id": str(uuid.uuid4()), "timestamp": datetime.now(timezone.utc), **fields}
        key = fields["order_id"] if event_type.startswith("ORDER_") else fields["product_id"]
        self._publisher.publish(event_type, record, key, schema_version)
        self.sent += 1

    def _receive_order_stock(self) -> None:
        for sku in ORDER_SKUS:
            self._send("PRODUCT_RECEIVED", {"product_id": sku, "zone_id": ORDER_ZONE, "quantity": ORDER_STOCK}, 1)
            self._stock[(sku, ORDER_ZONE)] = [ORDER_STOCK, 0]
        self._order_stock_ready = True

    # ---------- выбор операции ----------

    def _next_event(self) -> tuple[str, dict[str, Any], int | None]:
        kind = self._rng.choices(list(WEIGHTS), weights=list(WEIGHTS.values()))[0]
        event = getattr(self, f"_gen_{kind.lower()}")()
        return event if event is not None else self._gen_product_received()

    def _cells_with_available(self, minimum: int = 1) -> list[tuple[str, str]]:
        return [k for k, (avail, _) in self._stock.items() if avail >= minimum and k[1] in PRODUCT_ZONES]

    def _gen_product_received(self):
        sku, zone = self._rng.choice(PRODUCT_SKUS), self._rng.choice(PRODUCT_ZONES)
        qty = self._rng.randint(10, 100)
        self._stock.setdefault((sku, zone), [0, 0])[0] += qty
        fields = {"product_id": sku, "zone_id": zone, "quantity": qty}
        if self._rng.random() < 0.5:
            return "PRODUCT_RECEIVED", {**fields, "supplier_id": self._rng.choice(SUPPLIERS)}, 2
        return "PRODUCT_RECEIVED", fields, 1

    def _gen_product_shipped(self):
        cells = self._cells_with_available()
        if not cells:
            return None
        sku, zone = self._rng.choice(cells)
        qty = self._rng.randint(1, min(30, self._stock[(sku, zone)][0]))
        self._stock[(sku, zone)][0] -= qty
        return "PRODUCT_SHIPPED", {"product_id": sku, "zone_id": zone, "quantity": qty}, None

    def _gen_product_moved(self):
        cells = self._cells_with_available()
        if not cells:
            return None
        sku, zone = self._rng.choice(cells)
        target = self._rng.choice([z for z in PRODUCT_ZONES if z != zone])
        qty = self._rng.randint(1, min(20, self._stock[(sku, zone)][0]))
        self._stock[(sku, zone)][0] -= qty
        self._stock.setdefault((sku, target), [0, 0])[0] += qty
        return "PRODUCT_MOVED", {"product_id": sku, "from_zone_id": zone, "to_zone_id": target, "quantity": qty}, None

    def _gen_product_reserved(self):
        cells = self._cells_with_available()
        if not cells:
            return None
        sku, zone = self._rng.choice(cells)
        qty = self._rng.randint(1, min(10, self._stock[(sku, zone)][0]))
        cell = self._stock[(sku, zone)]
        cell[0] -= qty
        cell[1] += qty
        self._reservations.append((sku, zone, qty))
        return "PRODUCT_RESERVED", {"product_id": sku, "zone_id": zone, "quantity": qty}, None

    def _gen_product_released(self):
        if not self._reservations:
            return None
        sku, zone, qty = self._reservations.popleft()
        cell = self._stock[(sku, zone)]
        cell[0] += qty
        cell[1] -= qty
        return "PRODUCT_RELEASED", {"product_id": sku, "zone_id": zone, "quantity": qty}, None

    def _gen_inventory_counted(self):
        cells = [k for k in self._stock if k[1] in PRODUCT_ZONES]
        if not cells:
            return None
        sku, zone = self._rng.choice(cells)
        counted = max(0, self._stock[(sku, zone)][0] + self._rng.randint(-2, 2))
        self._stock[(sku, zone)][0] = counted
        return "INVENTORY_COUNTED", {"product_id": sku, "zone_id": zone, "counted_quantity": counted}, None

    def _gen_order_created(self):
        skus = self._rng.sample(ORDER_SKUS, self._rng.randint(1, 3))
        items = [{"product_id": sku, "zone_id": ORDER_ZONE, "quantity": self._rng.randint(1, 5)} for sku in skus]
        if any(self._stock[(i["product_id"], ORDER_ZONE)][0] < i["quantity"] for i in items):
            return None
        for item in items:
            cell = self._stock[(item["product_id"], ORDER_ZONE)]
            cell[0] -= item["quantity"]
            cell[1] += item["quantity"]
        order_id = f"GEN-ORDER-{uuid.uuid4().hex[:12]}"
        self._open_orders.append((order_id, time.monotonic()))
        self._order_items[order_id] = items
        return "ORDER_CREATED", {"order_id": order_id, "items": items}, None

    def _gen_order_completed(self):
        # Заказ завершается не раньше чем через 2 с после создания.
        if not self._open_orders or time.monotonic() - self._open_orders[0][1] < 2:
            return None
        order_id, _ = self._open_orders.popleft()
        for item in self._order_items.pop(order_id):
            self._stock[(item["product_id"], ORDER_ZONE)][1] -= item["quantity"]
        return "ORDER_COMPLETED", {"order_id": order_id}, None
