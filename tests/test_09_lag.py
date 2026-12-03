"""П. 1 и 9, сценарий 7 (шаги 6–8): make test-lag.

consumer_stopped — consumer остановлен: offset группы не двигаются, lag растёт, алерт ConsumerLagHigh
срабатывает (лаг отдаёт consumer-lag-exporter). consumer_restarted — consumer запущен снова: обработка
продолжается с закоммиченного offset (ни одно уже обработанное событие не приходит повторно), лаг падает.
"""

import pytest
import requests

from conftest import (
    CONSUMER_URL,
    committed_offsets,
    end_offsets,
    history,
    load_state,
    metric_sum,
    processed_outcome,
    prom_query,
    prom_value,
    publish,
    save_state,
    scrape,
    uid,
    wait_until,
)

STATE = "lag"
TOTAL_LAG = 'sum(max by (partition) (consumer_lag{group="warehouse-state-consumer"}))'


@pytest.mark.consumer_stopped
def test_lag_grows_and_alert_fires_while_consumer_is_stopped():
    with pytest.raises(requests.exceptions.ConnectionError):
        requests.get(f"{CONSUMER_URL}/health", timeout=3)
    committed_before = committed_offsets()

    zone = uid("IT-LAG-Z")
    events = [publish({"event_type": "PRODUCT_RECEIVED", "product_id": uid("IT-LAG"), "zone_id": zone, "quantity": 1})
              for _ in range(60)]
    assert committed_offsets() == committed_before

    lag = wait_until(lambda: (v := prom_value(TOTAL_LAG)) is not None and v >= 60 and v, timeout=60, what="lag >= 60")
    print(f"total consumer lag: {lag:.0f} messages")
    firing = wait_until(
        lambda: prom_query('ALERTS{alertname="ConsumerLagHigh", alertstate="firing"}'),
        timeout=120, interval=2, what="ConsumerLagHigh firing",
    )
    assert firing[0]["metric"]["severity"] == "warning"
    assert committed_offsets() == committed_before
    save_state(STATE, {"committed_before": committed_before, "end_before_restart": end_offsets(),
                       "events": [e["event_id"] for e in events], "products": [e["key"] for e in events]})


@pytest.mark.consumer_restarted
def test_processing_resumes_from_committed_offset():
    state = load_state(STATE)
    wait_until(lambda: requests.get(f"{CONSUMER_URL}/health", timeout=3).status_code == 200, timeout=120,
               what="consumer healthy")
    for event_id in state["events"]:
        assert wait_until(lambda e=event_id: processed_outcome(e), timeout=60, what="backlog processed") == "APPLIED"
    for product in state["products"]:
        assert len(history(product)) == 1
    ends = {int(p): o for p, o in state["end_before_restart"].items()}
    wait_until(lambda: all(committed_offsets()[p] >= o for p, o in ends.items()), timeout=60, what="offsets advanced")
    # Свежий процесс начал с закоммиченных offset: ни одно ранее обработанное сообщение не пришло повторно.
    samples = scrape()
    assert metric_sum(samples, "events_processed_total", outcome="DUPLICATE") == 0
    # Хвост трёх партиций обработан в порядке отправки (слияние по CreateTime): события генератора,
    # в том числе заказы на одни и те же товары из разных партиций, не признаны устаревшими и не ушли в DLQ.
    assert metric_sum(samples, "events_processed_total", outcome="IGNORED_STALE") == 0
    assert metric_sum(samples, "dlq_messages_total") == 0
    assert metric_sum(samples, "events_processed_total") >= len(state["events"])
    wait_until(lambda: (v := prom_value(TOTAL_LAG)) is not None and v < 20, timeout=90, interval=2, what="lag back down")
