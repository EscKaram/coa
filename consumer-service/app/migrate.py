"""Миграции Cassandra (контейнер cassandra-migrations, запускается при каждом docker compose up).

1. Ждёт, пока драйвер увидит CASSANDRA_EXPECTED_NODES живых нод (3): DDL применяется, когда весь кластер
   в строю, и схема сразу согласована на всех нодах.
2. Применяет migrations/V<N>__<name>.cql по возрастанию N. Выполненные версии записаны в
   warehouse.schema_migrations с контрольной суммой файла: уже применённый файл пропускается, изменённый
   после применения — ошибка (новое изменение схемы оформляется новым файлом).
3. После каждого файла ждёт согласования схемы между нодами (schema agreement).
Все DDL написаны с IF NOT EXISTS, поэтому файл, прерванный посередине, можно безопасно выполнить снова.
"""

import hashlib
import logging
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from cassandra import ConsistencyLevel
from cassandra.query import SimpleStatement

from whcommon.logging_setup import setup_logging

from .config import Settings
from .repository import build_cluster

logger = logging.getLogger("consumer.migrate")

_FILE_RE = re.compile(r"^V(?P<version>\d+)__(?P<name>[A-Za-z0-9_]+)\.cql$")


def split_statements(text: str) -> list[str]:
    """Выражения CQL файла. Строки-комментарии (--) отбрасываются; ';' разделяет выражения, кроме ';' внутри
    строковых литералов в одинарных кавычках ('' внутри литерала — экранированная кавычка)."""
    source = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    statements, current, in_string = [], [], False
    for char in source:
        if char == "'":
            in_string = not in_string
        if char == ";" and not in_string:
            statements.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    statements.append("".join(current).strip())
    if in_string:
        raise ValueError("unterminated string literal in migration")
    return [s for s in statements if s]


def wait_for_nodes(cluster, expected: int, timeout_s: int = 300):
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            session = cluster.connect()
            up = [h for h in cluster.metadata.all_hosts() if h.is_up]
            if len(up) >= expected:
                logger.info("cassandra nodes up", extra={"nodes": sorted(str(h.endpoint) for h in up)})
                return session
            logger.info("waiting for cassandra nodes", extra={"up": len(up), "expected": expected})
        except Exception as exc:  # noqa: BLE001 — кластер ещё поднимается
            logger.info("waiting for cassandra", extra={"error": str(exc)})
        if time.monotonic() > deadline:
            raise TimeoutError(f"{expected} cassandra nodes did not become available")
        time.sleep(3)


def main() -> int:
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    keyspace = settings.cassandra_keyspace
    cluster = build_cluster(settings, "QUORUM")
    session = wait_for_nodes(cluster, settings.expected_cassandra_nodes)

    files = []
    for path in sorted(settings.migrations_dir.glob("*.cql")):
        match = _FILE_RE.match(path.name)
        if not match:
            raise ValueError(f"unexpected migration file name: {path.name}")
        files.append((int(match["version"]), match["name"], path))
    files.sort()

    def applied_versions() -> dict[int, str]:
        if keyspace not in cluster.metadata.keyspaces or "schema_migrations" not in cluster.metadata.keyspaces[keyspace].tables:
            return {}
        rows = session.execute(
            SimpleStatement(f"SELECT version, checksum FROM {keyspace}.schema_migrations", consistency_level=ConsistencyLevel.QUORUM)
        )
        return {r.version: r.checksum for r in rows}

    applied = applied_versions()
    for version, name, path in files:
        text = Path(path).read_text(encoding="utf-8")
        checksum = hashlib.sha256(text.encode()).hexdigest()
        if version in applied:
            if applied[version] != checksum:
                raise RuntimeError(f"{path.name} was changed after it had been applied; add a new migration instead")
            logger.info("migration already applied", extra={"version": version, "file": path.name})
            continue
        started = time.monotonic()
        for statement in split_statements(text):
            session.execute(SimpleStatement(statement, consistency_level=ConsistencyLevel.QUORUM), timeout=60)
        if not cluster.control_connection.wait_for_schema_agreement(wait_time=60):
            raise RuntimeError(f"schema agreement not reached after {path.name}")
        session.execute(
            f"CREATE TABLE IF NOT EXISTS {keyspace}.schema_migrations "
            "(version int PRIMARY KEY, name text, checksum text, applied_at timestamp)"
        )
        cluster.control_connection.wait_for_schema_agreement(wait_time=60)
        session.execute(
            SimpleStatement(
                f"INSERT INTO {keyspace}.schema_migrations (version, name, checksum, applied_at) VALUES (%s, %s, %s, %s)",
                consistency_level=ConsistencyLevel.QUORUM,
            ),
            (version, name, checksum, datetime.now(timezone.utc)),
        )
        logger.info(
            "migration applied",
            extra={"version": version, "file": path.name, "duration_us": round((time.monotonic() - started) * 1e6)},
        )

    ks = cluster.metadata.keyspaces[keyspace]
    logger.info(
        "migrations finished",
        extra={"keyspace": keyspace, "replication": ks.replication_strategy.export_for_schema(), "tables": sorted(ks.tables)},
    )
    cluster.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
