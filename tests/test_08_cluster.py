"""П. 8, сценарий 6: кластер из 3 нод, RF=3 (NetworkTopologyStrategy), QUORUM, работа без одной ноды.

make test-cluster выполняет шаги по порядку:
  cluster_before — все ноды в строю, SKU получает 200 штук;
  docker stop cassandra-2 → node_down — CL ONE/QUORUM работают, ALL — нет; отгрузка 50 обрабатывается;
  docker stop cassandra-3 → quorum_lost — QUORUM недоступен: offset не коммитится, событие ждёт, /health = 503;
  docker start cassandra-3 → quorum_back — событие обработано без потерь и без DLQ;
  docker start cassandra-2 → node_back — нода снова в кластере и получила пропущенные записи (hints).
"""

import socket
import time

import pytest
import requests
from cassandra import ConsistencyLevel, Unavailable
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.query import SimpleStatement

from conftest import (
    CONSUMER_URL,
    KEYSPACE,
    cluster,
    committed_offsets,
    cql,
    end_offsets,
    inventory_row,
    load_state,
    metric_sum,
    processed_outcome,
    publish,
    publish_and_wait,
    save_state,
    scrape,
    uid,
    wait_until,
)

STATE = "cluster"


def read_at(level: int, product: str, zone: str):
    statement = SimpleStatement(
        "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
        consistency_level=level,
    )
    from conftest import cassandra

    return list(cassandra().execute(statement, (product, zone)))


def up_hosts() -> int:
    return sum(1 for h in cluster().metadata.all_hosts() if h.is_up)


# ---------- все ноды в строю ----------


@pytest.mark.cluster_before
def test_keyspace_replication_and_three_nodes():
    ks = cql("SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = %s", (KEYSPACE,))[0].replication
    assert ks["class"].endswith("NetworkTopologyStrategy") and ks["dc1"] == "3"
    peers = cql("SELECT peer, data_center FROM system.peers_v2")
    local = cql("SELECT data_center FROM system.local")
    assert len(peers) + 1 == 3 and {p.data_center for p in peers} | {local[0].data_center} == {"dc1"}
    wait_until(lambda: up_hosts() == 3, timeout=60, what="3 cassandra hosts up")
    health = requests.get(f"{CONSUMER_URL}/health", timeout=5).json()
    assert health["consistency"] == {"read": "QUORUM", "write": "QUORUM"}


@pytest.mark.cluster_before
def test_scenario_6_receive_with_all_nodes():
    sku, zone = uid("IT-SKU-006"), uid("IT-ZONE-A")
    publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 200})
    assert inventory_row(sku, zone).available_quantity == 200
    assert read_at(ConsistencyLevel.ALL, sku, zone)[0].available_quantity == 200
    save_state(STATE, {"sku": sku, "zone": zone})


# ---------- cassandra-2 остановлена ----------


@pytest.mark.node_down
def test_consistency_levels_with_one_node_down():
    state = load_state(STATE)
    wait_until(lambda: up_hosts() == 2, timeout=60, what="driver sees cassandra-2 down")
    assert read_at(ConsistencyLevel.ONE, state["sku"], state["zone"])[0].available_quantity == 200
    assert read_at(ConsistencyLevel.QUORUM, state["sku"], state["zone"])[0].available_quantity == 200
    with pytest.raises(Unavailable) as exc:
        read_at(ConsistencyLevel.ALL, state["sku"], state["zone"])
    assert exc.value.required_replicas == 3 and exc.value.alive_replicas == 2


@pytest.mark.node_down
def test_scenario_6_events_processed_without_one_node(dlq):
    state = load_state(STATE)
    before = scrape()
    shipped = publish_and_wait(
        {"event_type": "PRODUCT_SHIPPED", "product_id": state["sku"], "zone_id": state["zone"], "quantity": 50}
    )
    assert shipped["outcome"] == "APPLIED"
    assert inventory_row(state["sku"], state["zone"]).available_quantity == 150
    # Ещё несколько событий разных типов — все применены.
    sku, zone = uid("IT-SKU"), uid("IT-Z")
    for event in (
        {"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 30},
        {"event_type": "PRODUCT_RESERVED", "product_id": sku, "zone_id": zone, "quantity": 5},
        {"event_type": "INVENTORY_COUNTED", "product_id": sku, "zone_id": zone, "counted_quantity": 20},
    ):
        assert publish_and_wait(event)["outcome"] == "APPLIED"
    after = scrape()
    assert metric_sum(after, "cassandra_write_errors_total") == metric_sum(before, "cassandra_write_errors_total")
    assert metric_sum(after, "dlq_messages_total") == metric_sum(before, "dlq_messages_total")
    health = requests.get(f"{CONSUMER_URL}/health", timeout=5)
    assert health.status_code == 200, health.text
    assert len(health.json()["cassandra_live_hosts"]) == 2


# ---------- cassandra-2 и cassandra-3 остановлены: QUORUM недоступен ----------


@pytest.mark.quorum_lost
def test_event_waits_and_offset_is_not_committed_without_quorum():
    state = load_state(STATE)
    wait_until(lambda: up_hosts() == 1, timeout=60, what="driver sees two nodes down")
    result = publish({"event_type": "PRODUCT_SHIPPED", "product_id": state["sku"], "zone_id": state["zone"], "quantity": 30})
    time.sleep(15)
    # Событие не применено и не потеряно: offset не закоммичен, в DLQ не ушло, consumer повторяет попытки.
    assert committed_offsets()[result["partition"]] <= result["offset"]
    samples = scrape()
    assert metric_sum(samples, "event_processing_retries_total", source="cassandra") > 0
    # Response с кодом 503 ложен в булевом контексте, поэтому условие возвращает тело ответа.
    health = wait_until(
        lambda: (r := requests.get(f"{CONSUMER_URL}/health", timeout=5)).status_code == 503 and r.json(),
        timeout=30, what="/health 503",
    )
    assert health["checks"]["cassandra"] is False
    save_state(STATE, {**state, "pending": result, "stale_before": metric_sum(samples, "events_processed_total",
                                                                               outcome="IGNORED_STALE"),
                       "dlq_before": metric_sum(samples, "dlq_messages_total")})


@pytest.mark.quorum_back
def test_pending_event_is_applied_after_quorum_returns():
    state = load_state(STATE)
    pending = state["pending"]
    wait_until(lambda: processed_outcome(pending["event_id"]), timeout=180, interval=2, what="pending event processed")
    assert processed_outcome(pending["event_id"]) == "APPLIED"
    assert inventory_row(state["sku"], state["zone"]).available_quantity == 120
    wait_until(lambda: requests.get(f"{CONSUMER_URL}/health", timeout=5).status_code == 200, timeout=60, what="/health 200")
    # Хвост, накопленный за время без кворума (генератор пишет во все партиции), обработан в порядке
    # отправки: ни одно событие не признано устаревшим и не ушло в DLQ.
    wait_until(lambda: sum(end_offsets().values()) - sum(committed_offsets().values()) < 5, timeout=60,
               what="backlog drained")
    samples = scrape()
    assert metric_sum(samples, "events_processed_total", outcome="IGNORED_STALE") == state["stale_before"]
    assert metric_sum(samples, "dlq_messages_total") == state["dlq_before"]


# ---------- cassandra-2 снова в строю ----------


@pytest.mark.node_back
def test_node_rejoined_and_received_missed_writes():
    state = load_state(STATE)
    wait_until(lambda: up_hosts() == 3, timeout=240, interval=2, what="3 cassandra hosts up")
    cassandra_2 = socket.gethostbyname("cassandra-2")

    # Чтение с CL=ONE только с cassandra-2: пока она не получила hints, вернётся старое значение — поэтому
    # consumer читает с QUORUM. Ждём, пока hinted handoff доставит пропущенные записи.
    profile = ExecutionProfile(
        load_balancing_policy=WhiteListRoundRobinPolicy([cassandra_2]), consistency_level=ConsistencyLevel.ONE
    )
    only_node_2 = Cluster([cassandra_2], protocol_version=5, execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    try:
        session = only_node_2.connect(KEYSPACE)

        def node_2_value():
            rows = list(
                session.execute(
                    "SELECT available_quantity FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
                    (state["sku"], state["zone"]),
                )
            )
            return rows[0].available_quantity if rows else None

        wait_until(lambda: node_2_value() == 120, timeout=240, interval=3, what="cassandra-2 caught up (hints)")
    finally:
        only_node_2.shutdown()
    assert read_at(ConsistencyLevel.ALL, state["sku"], state["zone"])[0].available_quantity == 120
    assert requests.get(f"{CONSUMER_URL}/health", timeout=5).status_code == 200
    sku = uid("IT-SKU")
    received = publish_and_wait({"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": state["zone"], "quantity": 1})
    order = publish_and_wait({"event_type": "ORDER_CREATED", "order_id": uid("IT-ORD"),
                              "items": [{"product_id": sku, "zone_id": state["zone"], "quantity": 1}]})
    assert received["outcome"] == order["outcome"] == "APPLIED"
