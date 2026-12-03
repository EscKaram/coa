#!/usr/bin/env bash
# П. 8: уровни согласованности ONE / QUORUM / ALL на keyspace warehouse (NetworkTopologyStrategy, dc1: 3).
#
# Запросы идут через cqlsh на cassandra-1 в трёх состояниях кластера:
#   1) все три ноды работают;
#   2) остановлена cassandra-2 (одна реплика из трёх недоступна);
#   3) остановлены cassandra-2 и cassandra-3 (жива одна реплика).
# Чтение — SELECT строки зоны ZONE-A, запись — UPDATE того же описания (значение не меняется, повтор безопасен).
# При любом исходе (в том числе Ctrl+C) остановленные ноды запускаются снова, скрипт ждёт 3 ноды в статусе UN.
set -uo pipefail

COORDINATOR=cassandra-1
READ="SELECT zone_id, capacity FROM warehouse.zones WHERE zone_id = 'ZONE-A';"
WRITE="UPDATE warehouse.zones SET description = 'Стеллажи, ряд A' WHERE zone_id = 'ZONE-A';"

up_nodes() {
    docker exec "$COORDINATOR" nodetool status 2>/dev/null | grep -c '^UN' || true
}

wait_for_up() {
    local expected=$1 deadline=$((SECONDS + 240))
    until [ "$(up_nodes)" -eq "$expected" ]; do
        if [ "$SECONDS" -ge "$deadline" ]; then
            echo "!! за 240 с не дождались $expected нод UN" >&2
            return 1
        fi
        sleep 2
    done
}

restore() {
    echo
    echo "== Запуск остановленных нод"
    docker start cassandra-2 cassandra-3 >/dev/null
    wait_for_up 3 && docker exec "$COORDINATOR" nodetool status | grep -E '^(UN|DN|UJ)'
}
trap restore EXIT

# Выполняет запрос с заданным уровнем и печатает OK или ответ координатора (Unavailable и число реплик).
run() {
    local level=$1 kind=$2 query=$3 output message required alive
    if output=$(docker exec "$COORDINATOR" cqlsh -e "CONSISTENCY $level; $query" 2>&1); then
        printf '  %-7s %-6s OK\n' "$level" "$kind"
        return
    fi
    message=$(grep -oE 'Cannot achieve consistency level [A-Z_]+' <<<"$output" | head -1)
    required=$(grep -oE 'required_replicas[^0-9]*[0-9]+' <<<"$output" | grep -oE '[0-9]+$' | head -1)
    alive=$(grep -oE 'alive_replicas[^0-9]*[0-9]+' <<<"$output" | grep -oE '[0-9]+$' | head -1)
    if [ -n "$message" ]; then
        printf '  %-7s %-6s Unavailable: %s (нужно реплик: %s, живых: %s)\n' "$level" "$kind" "$message" "$required" "$alive"
    else
        printf '  %-7s %-6s ERROR: %s\n' "$level" "$kind" "$(grep -v '^Consistency level set' <<<"$output" | tr '\n' ' ')"
    fi
}

demo() {
    echo
    echo "== $1"
    docker exec "$COORDINATOR" nodetool status | grep -E '^(UN|DN|UJ)'
    for level in ONE QUORUM ALL; do
        run "$level" read "$READ"
        run "$level" write "$WRITE"
    done
}

wait_for_up 3 || exit 1
demo "Все ноды работают (RF=3: ONE=1, QUORUM=2, ALL=3 реплики)"

docker stop cassandra-2 >/dev/null
wait_for_up 2
demo "Остановлена cassandra-2: живы 2 реплики из 3"

docker stop cassandra-3 >/dev/null
wait_for_up 1
demo "Остановлены cassandra-2 и cassandra-3: жива 1 реплика из 3"
