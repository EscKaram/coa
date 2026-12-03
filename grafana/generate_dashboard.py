"""Генератор дашборда Grafana «Smart Warehouse — consumer» (grafana/dashboards/warehouse.json).

Запуск: python3 grafana/generate_dashboard.py grafana/dashboards/warehouse.json
Цвета: фиксированная категориальная палитра (тёмная тема) в постоянном порядке слотов, проверена на
различимость при нарушениях цветового зрения; статусные цвета — только для здоровья и порогов.
"""

import json
import sys

DS = {"type": "prometheus", "uid": "prometheus"}
# Категориальная палитра (тёмная тема), фиксированный порядок слотов; проверена validate_palette.js.
SLOTS = ["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"]
GOOD, WARNING, CRITICAL = "#0aac23", "#fbb315", "#dc3c3d"
TEXT = "#efefef"
ORDINAL = ["#84b9f3", "#338ced", "#1b64be"]  # p50, p95, p99
EVENT_TYPES = ["PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
               "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED"]
C = 'job="warehouse-consumer"'
G = 'group="warehouse-state-consumer"'

panels = []
pid = [0]


def nid():
    pid[0] += 1
    return pid[0]


def color_overrides(names, colors):
    return [{"matcher": {"id": "byName", "options": n},
             "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
            for n, c in zip(names, colors, strict=False)]


def target(expr, legend="", ref="A", instant=False, fmt="time_series"):
    t = {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "range": not instant,
         "instant": instant, "format": fmt}
    return t


def stat(title, expr, x, unit="none", thresholds=None, mappings=None, desc="", decimals=None):
    fc = {"unit": unit, "color": {"mode": "thresholds"},
          "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": TEXT, "value": None}]},
          "mappings": mappings or []}
    if decimals is not None:
        fc["decimals"] = decimals
    panels.append({
        "id": nid(), "type": "stat", "title": title, "description": desc, "datasource": DS,
        "gridPos": {"h": 4, "w": 4, "x": x, "y": 0},
        "targets": [target(expr, instant=True)],
        "fieldConfig": {"defaults": fc, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                    "colorMode": "value", "graphMode": "none", "textMode": "value", "justifyMode": "center",
                    "orientation": "auto", "showPercentChange": False, "wideLayout": True},
    })


def timeseries(title, targets, grid, unit="none", draw="line", overrides=None, desc="", legend_calcs=("lastNotNull", "max"),
               thresholds=None, show_legend=True, decimals=None, min0=True):
    custom = {"drawStyle": draw, "lineWidth": 2, "fillOpacity": 80 if draw == "bars" else 0,
              "pointSize": 8, "showPoints": "never", "spanNulls": False, "lineInterpolation": "linear",
              "barAlignment": 0, "gradientMode": "none", "axisBorderShow": False, "axisPlacement": "auto",
              # Столбцы — счётчики за минуту (increase[1m]): шаг запроса 1 мин (interval ниже), столбцы минут
              # не перекрываются, серии складываются в стопку.
              "stacking": {"mode": "normal" if draw == "bars" else "none", "group": "A"},
              "barWidthFactor": 0.8,
              "thresholdsStyle": {"mode": "dashed" if thresholds else "off"}}
    defaults = {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"},
                "thresholds": {"mode": "absolute", "steps": thresholds or [{"color": "transparent", "value": None}]}}
    if min0:
        defaults["min"] = 0
    if decimals is not None:
        defaults["decimals"] = decimals
    panel = {
        "id": nid(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
        "gridPos": grid, "targets": targets,
        "fieldConfig": {"defaults": defaults, "overrides": overrides or []},
        "options": {"legend": {"showLegend": show_legend, "displayMode": "table", "placement": "right",
                               "calcs": list(legend_calcs)},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
    }
    if draw == "bars":
        panel["interval"] = "1m"
    panels.append(panel)


# ---------- ряд 1: показатели ----------
stat("Consumer /health",
     f'max(consumer_healthy{{{C}}}) or on() vector(-1)', 0,
     thresholds=[{"color": CRITICAL, "value": None}, {"color": GOOD, "value": 1}],
     mappings=[{"type": "value", "options": {"1": {"text": "UP", "color": GOOD},
                                             "0": {"text": "DOWN (503)", "color": CRITICAL},
                                             "-1": {"text": "NO DATA", "color": CRITICAL}}}],
     desc="1 = GET /health отвечает 200: consumer в группе Kafka и Cassandra доступна с QUORUM. NO DATA — consumer не отвечает.")
stat("Consumer lag, сообщений",
     f'sum(max by (partition) (consumer_lag{{{G}}}))', 4,
     thresholds=[{"color": TEXT, "value": None}, {"color": WARNING, "value": 50}],
     desc="Сумма по партициям: конец партиции − закоммиченный offset группы. Порог алерта ConsumerLagHigh — 50.")
stat("Throughput, событий/с",
     f'sum(rate(events_processed_total{{{C}}}[1m]))', 8, unit="none", decimals=1,
     desc="Обработанные события в секунду (все исходы), среднее за 1 мин.")
stat("Время обработки p95",
     f'histogram_quantile(0.95, sum by (le) (rate(event_processing_duration_seconds_bucket{{{C}}}[5m])))', 12,
     unit="s", desc="95-й перцентиль event_processing_duration_seconds за 5 мин: от poll до commit offset.")
stat("В DLQ за 1 ч",
     f'sum(increase(dlq_messages_total{{{C}}}[1h]))', 16, decimals=0,
     thresholds=[{"color": TEXT, "value": None}, {"color": WARNING, "value": 1}],
     desc="События, отправленные в warehouse-events-dlq за последний час.")
stat("Алерты warning / critical",
     'count(ALERTS{alertstate="firing", severity=~"warning|critical"}) or on() vector(0)', 20, decimals=0,
     thresholds=[{"color": TEXT, "value": None}, {"color": CRITICAL, "value": 1}],
     desc="Число правил Prometheus уровня warning или critical в состоянии firing (prometheus/alerts.yml). "
          "Информационные (EventsInDeadLetterQueue) и все pending — в таблице внизу.")

# ---------- ряд 2: лаг и throughput ----------
timeseries(
    "Consumer lag по партициям",
    [target(f'max by (partition) (consumer_lag{{{G}}})', "partition {{partition}}")],
    {"h": 9, "w": 12, "x": 0, "y": 4}, unit="none", decimals=0,
    overrides=color_overrides([f"partition {i}" for i in range(3)], SLOTS[:3]),
    thresholds=[{"color": "transparent", "value": None}, {"color": WARNING, "value": 50}],
    desc="consumer_lag: конец партиции − закоммиченный offset группы warehouse-state-consumer. Серии consumer и "
         "consumer-lag-exporter совпадают и объединены max; exporter продолжает отдавать лаг, когда consumer остановлен. "
         "Пунктир — порог алерта (50, по сумме партиций).")
timeseries(
    "Throughput по типам событий, событий/с",
    [target(f'sum by (event_type) (rate(events_processed_total{{{C}}}[1m]))', "{{event_type}}")],
    {"h": 9, "w": 12, "x": 12, "y": 4}, unit="none", decimals=2,
    overrides=color_overrides(EVENT_TYPES, SLOTS), legend_calcs=("lastNotNull", "mean"),
    desc="rate(events_processed_total[1m]) по event_type, все исходы обработки.")

# ---------- ряд 3: ошибки Cassandra и задержка ----------
timeseries(
    "Ошибки записи в Cassandra, за минуту",
    [target(f'sum by (error_type) (increase(cassandra_write_errors_total{{{C}}}[1m]))', "{{error_type}}")],
    {"h": 8, "w": 12, "x": 0, "y": 13}, unit="none", draw="bars", decimals=0,
    overrides=color_overrides(["WriteTimeout", "Unavailable", "NoHostAvailable", "OperationTimedOut", "WriteFailure"], SLOTS[:5]),
    legend_calcs=("max",),
    desc="cassandra_write_errors_total по типу исключения драйвера: каждая неудачная попытка записи logged batch, "
         "increase за 1 мин; в легенде — максимум за минуту. Нули — ошибок не было.")
timeseries(
    "Время обработки события (p50 / p95 / p99)",
    [target(f'histogram_quantile({q}, sum by (le) (rate(event_processing_duration_seconds_bucket{{{C}}}[1m])))', name, ref)
     for q, name, ref in ((0.5, "p50", "A"), (0.95, "p95", "B"), (0.99, "p99", "C"))],
    {"h": 8, "w": 12, "x": 12, "y": 13}, unit="s",
    overrides=color_overrides(["p50", "p95", "p99"], ORDINAL), legend_calcs=("lastNotNull", "max"),
    desc="event_processing_duration_seconds: от получения сообщения из Kafka до commit offset, включая чтения и batch в Cassandra.")

# ---------- ряд 4: исходы, DLQ, алерты ----------
timeseries(
    "Исходы обработки, событий/с",
    [target(f'sum by (outcome) (rate(events_processed_total{{{C}}}[1m]))', "{{outcome}}")],
    {"h": 8, "w": 8, "x": 0, "y": 21}, unit="none", decimals=2,
    overrides=color_overrides(["APPLIED", "DUPLICATE", "IGNORED_STALE", "DLQ"], SLOTS[:4]),
    legend_calcs=("lastNotNull",),
    desc="APPLIED — изменение записано; DUPLICATE — event_id уже обработан; IGNORED_STALE — событие старше состояния; DLQ — в warehouse-events-dlq.")
timeseries(
    "DLQ по кодам ошибок, за минуту",
    # Редкие коды сводятся в OTHER через отдельную метку code_group: замена самой error_code дала бы серии
    # с одинаковым набором меток, и Prometheus отклонил бы запрос.
    [target('sum by (code_group) (label_replace(label_replace(increase(dlq_messages_total{%s}[1m]), '
            '"code_group", "$1", "error_code", "(.*)"), "code_group", "OTHER", "error_code", '
            '"UNKNOWN_SCHEMA|UNKNOWN_EVENT_TYPE|ORDER_ALREADY_EXISTS|CASSANDRA_WRITE_REJECTED|PROCESSING_ERROR")) > 0'
            % C, "{{code_group}}")],
    {"h": 8, "w": 8, "x": 8, "y": 21}, unit="none", draw="bars", decimals=0,
    overrides=color_overrides(["VALIDATION_ERROR", "DESERIALIZATION_ERROR", "INSUFFICIENT_STOCK", "INSUFFICIENT_RESERVED",
                               "ORDER_NOT_FOUND", "ORDER_STATE_CONFLICT", "CAPACITY_EXCEEDED", "OTHER"], SLOTS),
    legend_calcs=("max",),
    desc="dlq_messages_total по error_code, increase за 1 мин; показаны только минуты с событиями, в легенде — "
         "максимум за минуту. OTHER: UNKNOWN_SCHEMA, UNKNOWN_EVENT_TYPE, ORDER_ALREADY_EXISTS, "
         "CASSANDRA_WRITE_REJECTED, PROCESSING_ERROR.")
panels.append({
    "id": nid(), "type": "table", "title": "Алерты Prometheus (pending / firing)", "datasource": DS,
    "description": "Правила из prometheus/alerts.yml; полный список — http://localhost:9090/alerts.",
    "gridPos": {"h": 8, "w": 8, "x": 16, "y": 21},
    "targets": [target('ALERTS{alertstate=~"pending|firing"}', instant=True, fmt="table")],
    "fieldConfig": {"defaults": {"custom": {"align": "auto", "cellOptions": {"type": "auto"}}}, "overrides": []},
    "options": {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}},
    "transformations": [{"id": "organize", "options": {
        "excludeByName": {"Time": True, "Value": True, "__name__": True, "job": True, "instance": True},
        "indexByName": {"alertname": 0, "alertstate": 1, "severity": 2}}}],
})

# ---------- ряд 5: служебное ----------
timeseries(
    "Повторы обработки после временных ошибок, за минуту",
    [target(f'sum by (source) (increase(event_processing_retries_total{{{C}}}[1m]))', "{{source}}")],
    {"h": 7, "w": 12, "x": 0, "y": 29}, unit="none", draw="bars", decimals=0,
    overrides=color_overrides(["cassandra", "schema_registry", "dlq"], SLOTS[:3]), legend_calcs=("max",),
    desc="Сообщение не обработано из-за временной недоступности Cassandra, Schema Registry или DLQ: offset не "
         "закоммичен, обработка повторена после паузы. В легенде — максимум за минуту.")
timeseries(
    "Конец партиции и закоммиченный offset",
    [target('max by (partition) (kafka_topic_end_offset{topic="warehouse-events"})', "end, partition {{partition}}", "A"),
     target(f'max by (partition) (consumer_committed_offset{{{G}}})', "committed, partition {{partition}}", "B")],
    {"h": 7, "w": 12, "x": 12, "y": 29}, unit="none", decimals=0, min0=False,
    overrides=color_overrides([f"end, partition {i}" for i in range(3)] + [f"committed, partition {i}" for i in range(3)],
                              SLOTS[:3] + SLOTS[:3])
    + [{"matcher": {"id": "byRegexp", "options": "committed.*"},
        "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [10, 10]}}]}],
    legend_calcs=("lastNotNull",),
    desc="Сплошная линия — конец партиции, пунктир — offset группы; расстояние между ними и есть lag.")

dashboard = {
    "uid": "smart-warehouse",
    "title": "Smart Warehouse — consumer",
    "description": "Consumer Service: lag, throughput, ошибки Cassandra, DLQ, алерты (ДЗ 6, пункт 9).",
    "tags": ["warehouse", "kafka", "cassandra"],
    "timezone": "utc",
    "editable": False,
    "graphTooltip": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "schemaVersion": 39,
    "version": 1,
    "style": "dark",
    "templating": {"list": []},
    "annotations": {"list": []},
    "links": [],
    "panels": panels,
}
json.dump(dashboard, open(sys.argv[1], "w"), ensure_ascii=False, indent=2)
print(len(panels), "panels")
