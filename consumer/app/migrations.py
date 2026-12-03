"""Простой раннер миграций для Cassandra (аналог Flyway).

При старте consumer:
  1. создаёт keyspace (NetworkTopologyStrategy, RF из окружения), если его нет;
  2. создаёт таблицу schema_migrations;
  3. применяет по порядку файлы migrations/V<номер>__<имя>.cql, которых ещё нет в schema_migrations.
После каждого DDL драйвер сам ждёт schema agreement (все ноды видят одну версию схемы).
"""
import logging
import re
from datetime import datetime, timezone
from pathlib import Path

from cassandra import ConsistencyLevel, InvalidRequest
from cassandra.query import SimpleStatement

log = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).resolve().parent.parent / "migrations"
FILE_RE = re.compile(r"^V(\d+)__(.+)\.cql$")


def _statements(text: str):
    # убираем комментарии и режем по ';'
    lines = [line for line in text.splitlines() if not line.strip().startswith("--")]
    cleaned = "\n".join(line.split("--", 1)[0] if "--" in line else line for line in lines)
    return [s.strip() for s in cleaned.split(";") if s.strip()]


def run(session, keyspace: str, dc: str, replication_factor: int) -> None:
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {keyspace} "
        f"WITH replication = {{'class': 'NetworkTopologyStrategy', '{dc}': {replication_factor}}}")
    session.set_keyspace(keyspace)
    session.execute(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "version int PRIMARY KEY, name text, applied_at timestamp)")

    applied = {row.version for row in session.execute(
        SimpleStatement("SELECT version FROM schema_migrations", consistency_level=ConsistencyLevel.QUORUM))}

    files = sorted(
        (int(m.group(1)), m.group(2), path)
        for path in MIGRATIONS_DIR.glob("*.cql")
        if (m := FILE_RE.match(path.name)))

    for version, name, path in files:
        if version in applied:
            continue
        log.info("applying migration V%s %s", version, name)
        for stmt in _statements(path.read_text(encoding="utf-8")):
            try:
                session.execute(stmt, timeout=60)
            except InvalidRequest as exc:
                # повторный запуск после сбоя посреди миграции: колонка/таблица уже есть
                if "already exist" in str(exc) or "conflicts with an existing column" in str(exc):
                    log.warning("migration V%s: statement already applied, skipping: %s", version, exc)
                else:
                    raise
        session.execute(
            SimpleStatement("INSERT INTO schema_migrations (version, name, applied_at) VALUES (%s, %s, %s)",
                            consistency_level=ConsistencyLevel.QUORUM),
            (version, name, datetime.now(timezone.utc)))
    log.info("migrations up to date")
