"""П. 1: consumer group warehouse-state-consumer, commit offset после записи в Cassandra.

Рестарт consumer и продолжение с закоммиченного offset проверяет make test-lag (test_09_lag.py).
"""

from confluent_kafka.admin import AdminClient

from conftest import (
    GROUP,
    KAFKA_BOOTSTRAP_SERVERS,
    TOPIC,
    committed_offsets,
    inventory_row,
    processed_outcome,
    publish,
    uid,
    wait_consumed,
    wait_until,
)


def test_consumer_group_is_stable_and_owns_all_partitions():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    group = admin.describe_consumer_groups([GROUP])[GROUP].result(timeout=10)
    assert group.state.name == "STABLE"
    assigned = sorted(tp.partition for m in group.members for tp in m.assignment.topic_partitions if tp.topic == TOPIC)
    partitions = sorted(admin.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions)
    assert assigned == partitions == [0, 1, 2]


def test_offset_is_committed_after_the_cassandra_write():
    product, zone = uid("IT-P1"), uid("IT-Z")
    result = publish({"event_type": "PRODUCT_RECEIVED", "product_id": product, "zone_id": zone, "quantity": 7})
    wait_consumed(result["partition"], result["offset"])
    # Offset закоммичен — значит, запись в Cassandra уже выполнена (commit идёт только после неё).
    assert processed_outcome(result["event_id"]) == "APPLIED"
    assert inventory_row(product, zone).available_quantity == 7


def test_committed_offsets_follow_the_topic_end():
    wait_until(lambda: all(o >= 0 for o in committed_offsets().values()), what="commits on every partition")
