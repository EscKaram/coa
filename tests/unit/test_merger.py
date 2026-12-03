"""Слияние партиций по CreateTime (app/merger.py)."""

from dataclasses import dataclass

from app.merger import PartitionMerger


@dataclass(frozen=True)
class Msg:
    p: int
    o: int
    ts: int

    def partition(self) -> int:
        return self.p

    def offset(self) -> int:
        return self.o

    def timestamp(self) -> tuple[int, int]:
        return 1, self.ts  # TIMESTAMP_CREATE_TIME


def merger(*partitions: tuple[int, int, int], max_idle_s: float = 1.0) -> PartitionMerger:
    m = PartitionMerger(max_idle_s)
    for partition, next_offset, high in partitions:
        m.assign(partition, next_offset, high)
    return m


def drain(m: PartitionMerger, now: float = 0.0) -> list[Msg]:
    out = []
    while (msg := m.next(now)) is not None:
        out.append(msg)
        m.pop(msg)
    return out


def test_backlog_of_three_partitions_is_processed_in_create_time_order():
    m = merger((0, 0, 3), (1, 0, 2), (2, 0, 2))
    # librdkafka отдаёт партиции пачками в произвольном порядке.
    for msg in [Msg(1, 0, 20), Msg(1, 1, 50), Msg(0, 0, 10), Msg(0, 1, 30), Msg(0, 2, 60), Msg(2, 0, 40), Msg(2, 1, 70)]:
        m.add(msg)
    assert [msg.ts for msg in drain(m)] == [10, 20, 30, 40, 50, 60, 70]


def test_order_inside_a_partition_is_never_changed():
    m = merger((0, 0, 2), (1, 0, 1))
    m.add(Msg(0, 0, 50))
    m.add(Msg(0, 1, 10))  # producer прислал событие с меньшим временем позже — порядок offset сохраняется
    m.add(Msg(1, 0, 30))
    assert [(msg.p, msg.o) for msg in drain(m)] == [(1, 0), (0, 0), (0, 1)]


def test_waits_for_partition_with_unread_messages():
    m = merger((0, 0, 5), (1, 0, 5), max_idle_s=1.0)
    m.add(Msg(0, 0, 100))
    assert m.lagging() == [1]
    assert m.next(now=10.0) is None  # partition 1 ещё может отдать более раннее сообщение
    assert m.next(now=10.5) is None
    m.add(Msg(1, 0, 50))
    assert m.next(now=10.6) == Msg(1, 0, 50)


def test_caught_up_partition_does_not_block():
    m = merger((0, 0, 5), (1, 7, 7))  # в partition 1 всё прочитано
    m.add(Msg(0, 0, 100))
    assert m.lagging() == []
    assert m.next(now=0.0) == Msg(0, 0, 100)


def test_partition_that_does_not_deliver_is_skipped_after_max_idle():
    m = merger((0, 0, 5), (1, 0, 5), max_idle_s=1.0)
    m.add(Msg(0, 0, 100))
    m.add(Msg(0, 1, 101))
    assert m.next(now=0.0) is None
    first = m.next(now=1.0)
    assert first == Msg(0, 0, 100) and m.waited_out() == [1]
    m.pop(first)
    assert m.next(now=1.0) == Msg(0, 1, 101)  # повторно не ждём
    # Партиция снова отдаёт сообщения — её снова ждут.
    m.add(Msg(1, 0, 90))
    assert m.waited_out() == []


def test_high_watermark_updates_and_unknown_offsets():
    m = merger((0, 0, 1), (1, -1, -1))
    m.add(Msg(0, 0, 1))
    assert m.lagging() == [1]  # неизвестно, есть ли данные, — ждём (не дольше max_idle_s)
    m.assign(1, 3, 3)
    assert m.lagging() == []
    m.update_high(1, 4)
    m.update_high(1, -1001)  # «нет данных» не сбрасывает известное значение
    assert m.lagging() == [1]


def test_revoke_drops_buffer_and_ignores_late_messages():
    m = merger((0, 0, 2), (1, 0, 2))
    m.add(Msg(1, 0, 5))
    m.revoke(1)
    m.add(Msg(1, 1, 6))
    m.add(Msg(0, 0, 10))
    assert drain(m) == [Msg(0, 0, 10)]
    assert m.partitions == [0]


def test_head_is_kept_until_popped():
    m = merger((0, 0, 1))
    m.add(Msg(0, 0, 1))
    assert m.next(0.0) == m.next(0.0) == Msg(0, 0, 1)  # временная ошибка: та же голова повторно
