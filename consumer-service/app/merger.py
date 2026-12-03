"""Порядок обработки между партициями: слияние по времени записи в Kafka (CreateTime).

Kafka гарантирует порядок только внутри партиции. Товарные события идут с ключом product_id, события
заказов — с ключом order_id, поэтому одну строку остатка (товар + зона) меняют события из разных партиций:
два заказа на один товар почти всегда лежат в разных партициях. Пока consumer успевает за потоком, порядок
совпадает с порядком отправки. Но когда накопился хвост (consumer был остановлен, Cassandra недоступна),
librdkafka отдаёт сообщения партиций в произвольном чередовании, и правило пункта 6 («событие старше
последнего обработанного для строки игнорируется») отбросило бы корректные события: ORDER_CREATED,
отправленный раньше, но прочитанный позже ORDER_CREATED другого заказа на тот же товар.

Поэтому consumer держит небольшой буфер на каждую партицию и всегда берёт из голов буферов сообщение с
наименьшим CreateTime (временем отправки в WMS), как Kafka Streams. Внутри партиции порядок по offset
не меняется никогда, берётся только голова буфера. Если буфер партиции пуст, а в партиции есть
непрочитанные сообщения (известный high watermark больше следующего offset), слияние ждёт её не дольше
max_idle_s и затем идёт дальше без неё, пока от неё не придёт сообщение: зависшая партиция не
останавливает остальные.

Сложность выбора — O(P) по числу назначенных партиций (здесь 3) на каждое сообщение. Буфер ограничен:
при max_buffered сообщениях партиция ставится на паузу (см. consumer.py).
"""

from collections import deque
from typing import Protocol


class KafkaMessage(Protocol):
    def partition(self) -> int: ...

    def offset(self) -> int: ...

    def timestamp(self) -> tuple[int, int]: ...


def order_key(msg: KafkaMessage) -> tuple[int, int, int]:
    return msg.timestamp()[1], msg.partition(), msg.offset()


class PartitionMerger:
    def __init__(self, max_idle_s: float):
        self.max_idle_s = max_idle_s
        self._buffers: dict[int, deque[KafkaMessage]] = {}
        self._next_offset: dict[int, int] = {}  # следующий offset, который придёт из партиции (<0 — неизвестен)
        self._high: dict[int, int] = {}  # последний известный high watermark (<0 — неизвестен)
        self._skipped: set[int] = set()  # партиции, которые не дождались за max_idle_s
        self._waiting_since: float | None = None

    # ---------- назначение партиций ----------

    def assign(self, partition: int, next_offset: int, high: int) -> None:
        self._buffers[partition] = deque()
        self._next_offset[partition] = next_offset
        self._high[partition] = high
        self._skipped.discard(partition)

    def revoke(self, partition: int) -> None:
        # Непрочитанное из буфера придёт снова с закоммиченного offset тому, кто получит партицию.
        self._buffers.pop(partition, None)
        self._next_offset.pop(partition, None)
        self._high.pop(partition, None)
        self._skipped.discard(partition)

    @property
    def partitions(self) -> list[int]:
        return sorted(self._buffers)

    # ---------- поступление сообщений ----------

    def add(self, msg: KafkaMessage) -> None:
        partition = msg.partition()
        buffer = self._buffers.get(partition)
        if buffer is None:  # сообщение партиции, которая уже отозвана
            return
        buffer.append(msg)
        self._next_offset[partition] = msg.offset() + 1
        self._skipped.discard(partition)

    def update_high(self, partition: int, high: int) -> None:
        if partition in self._high and high >= 0:
            self._high[partition] = max(self._high[partition], high)

    def buffered(self, partition: int) -> int:
        buffer = self._buffers.get(partition)
        return len(buffer) if buffer is not None else 0

    def empty_partitions(self) -> list[int]:
        return [p for p, buffer in self._buffers.items() if not buffer]

    # ---------- выбор следующего сообщения ----------

    def lagging(self) -> list[int]:
        """Пустые партиции, в которых ещё есть непрочитанные сообщения (или это неизвестно)."""
        result = []
        for partition, buffer in self._buffers.items():
            if buffer or partition in self._skipped:
                continue
            next_offset, high = self._next_offset[partition], self._high[partition]
            if next_offset < 0 or high < 0 or next_offset < high:
                result.append(partition)
        return result

    def next(self, now: float) -> KafkaMessage | None:
        """Голова с наименьшим CreateTime, либо None: буферы пусты или ждём отстающую партицию."""
        heads = [buffer[0] for buffer in self._buffers.values() if buffer]
        if not heads:
            self._waiting_since = None
            return None
        lagging = self.lagging()
        if lagging:
            if self._waiting_since is None:
                self._waiting_since = now
            if now - self._waiting_since < self.max_idle_s:
                return None
            self._skipped.update(lagging)
        self._waiting_since = None
        return min(heads, key=order_key)

    def waited_out(self) -> list[int]:
        return sorted(self._skipped)

    def pop(self, msg: KafkaMessage) -> None:
        buffer = self._buffers.get(msg.partition())
        if buffer and buffer[0] is msg:
            buffer.popleft()
