"""П. 9, сценарий 7 (шаги 1–5): /health, /metrics, Prometheus, алерты, дашборд Grafana."""

import requests

from conftest import (
    CONSUMER_URL,
    GRAFANA_URL,
    PROMETHEUS_URL,
    metric_sum,
    prom_query,
    publish_and_wait,
    scrape,
    uid,
    wait_until,
)


def test_health_is_200_with_checks():
    response = requests.get(f"{CONSUMER_URL}/health", timeout=5)
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "UP"
    assert body["checks"] == {"kafka": True, "consumer_group": True, "consumer_loop": True, "cassandra": True}
    assert body["assigned_partitions"] == [0, 1, 2]


def test_metrics_endpoint_exposes_required_metrics():
    text = requests.get(f"{CONSUMER_URL}/metrics", timeout=5).text
    for line in (
        "# TYPE consumer_lag gauge",
        "# TYPE events_processed_total counter",
        "# TYPE event_processing_duration_seconds histogram",
        "# TYPE cassandra_write_errors_total counter",
    ):
        assert line in text, line
    samples = scrape()
    lag_partitions = sorted(dict(lbls)["partition"] for (name, lbls) in samples if name == "consumer_lag")
    assert lag_partitions == ["0", "1", "2"]
    assert any(name == "event_processing_duration_seconds_bucket" for name, _ in samples)


def test_scenario_7_ten_events_increase_counters():
    before = scrape()
    sku, zone, order_id = uid("IT-SKU"), uid("IT-Z"), uid("IT-ORD")
    events = [
        {"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 100},
        {"event_type": "PRODUCT_RECEIVED", "product_id": sku, "zone_id": zone, "quantity": 5, "supplier_id": "SUP-7"},
        {"event_type": "PRODUCT_RESERVED", "product_id": sku, "zone_id": zone, "quantity": 10},
        {"event_type": "PRODUCT_RELEASED", "product_id": sku, "zone_id": zone, "quantity": 5},
        {"event_type": "PRODUCT_MOVED", "product_id": sku, "from_zone_id": zone, "to_zone_id": zone + "-B", "quantity": 5},
        {"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone, "quantity": 5},
        {"event_type": "INVENTORY_COUNTED", "product_id": sku, "zone_id": zone, "counted_quantity": 80},
        {"event_type": "ORDER_CREATED", "order_id": order_id, "items": [{"product_id": sku, "zone_id": zone, "quantity": 3}]},
        {"event_type": "ORDER_COMPLETED", "order_id": order_id},
        {"event_type": "PRODUCT_SHIPPED", "product_id": sku, "zone_id": zone, "quantity": 1},
    ]
    for event in events:
        assert publish_and_wait(event)["outcome"] == "APPLIED"
    after = scrape()
    for event_type in {e["event_type"] for e in events}:
        expected = sum(1 for e in events if e["event_type"] == event_type)
        delta = metric_sum(after, "events_processed_total", event_type=event_type) - metric_sum(
            before, "events_processed_total", event_type=event_type
        )
        assert delta >= expected, event_type
    count = metric_sum(after, "event_processing_duration_seconds_count") - metric_sum(
        before, "event_processing_duration_seconds_count"
    )
    assert count >= len(events)


def test_prometheus_scrapes_consumer_and_lag_exporter():
    def targets_up():
        targets = requests.get(f"{PROMETHEUS_URL}/api/v1/targets", timeout=5).json()["data"]["activeTargets"]
        return {t["labels"]["job"]: t["health"] for t in targets}

    health = wait_until(lambda: (h := targets_up()).get("warehouse-consumer") == "up" and h, what="targets up")
    assert health["consumer-lag-exporter"] == "up"
    result = wait_until(lambda: prom_query('max by (partition) (consumer_lag{group="warehouse-state-consumer"})'),
                        what="consumer_lag in Prometheus")
    assert sorted(r["metric"]["partition"] for r in result) == ["0", "1", "2"]
    rate = prom_query('sum(rate(events_processed_total{job="warehouse-consumer"}[1m]))')
    assert rate and float(rate[0]["value"][1]) > 0


def test_alert_rules_are_loaded():
    groups = requests.get(f"{PROMETHEUS_URL}/api/v1/rules", timeout=5).json()["data"]["groups"]
    rules = {r["name"]: r for g in groups for r in g["rules"]}
    assert {"ConsumerLagHigh", "ConsumerDown", "ConsumerUnhealthy", "CassandraWriteErrors"} <= set(rules)
    assert "consumer_lag" in rules["ConsumerLagHigh"]["query"]
    assert rules["ConsumerLagHigh"]["health"] == "ok"


def test_grafana_dashboard_has_required_panels():
    auth = ("admin", "admin")
    dashboard = requests.get(f"{GRAFANA_URL}/api/dashboards/uid/smart-warehouse", auth=auth, timeout=5).json()["dashboard"]
    titles = [p["title"] for p in dashboard["panels"]]
    exprs = " ".join(t["expr"] for p in dashboard["panels"] for t in p.get("targets", []))
    assert any("lag" in t.lower() and "парти" in t.lower() for t in titles)
    assert any("throughput" in t.lower() for t in titles)
    assert any("cassandra" in t.lower() for t in titles)
    for metric in ("consumer_lag", "events_processed_total", "cassandra_write_errors_total"):
        assert metric in exprs
    ds = requests.get(f"{GRAFANA_URL}/api/datasources/uid/prometheus/health", auth=auth, timeout=10).json()
    assert ds["status"] == "OK", ds
