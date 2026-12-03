"""Работа с Cassandra: подключение, чтение состояния, атомарная запись (LOGGED BATCH)."""
import logging
import time
from datetime import datetime, timezone

from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from . import config, metrics
from .model import InventoryRow, Order, ProductTotals, ProcessedMark, WritePlan

log = logging.getLogger(__name__)


def _utc(value):
    """Драйвер возвращает timestamp без часового пояса (UTC). Приводим к aware, чтобы сравнивать."""
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


def _now():
    return datetime.now(timezone.utc)


def connect(retries: int = 60, delay: float = 5.0):
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=config.CASSANDRA_LOCAL_DC)),
        consistency_level=ConsistencyLevel.name_to_value[config.CASSANDRA_READ_CONSISTENCY],
        request_timeout=10,
    )
    cluster = Cluster(config.CASSANDRA_CONTACT_POINTS, port=config.CASSANDRA_PORT,
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    for attempt in range(1, retries + 1):
        try:
            session = cluster.connect()
            log.info("connected to cassandra", extra={"hosts": config.CASSANDRA_CONTACT_POINTS})
            return cluster, session
        except NoHostAvailable as exc:
            log.warning("cassandra not ready (attempt %s/%s): %s", attempt, retries, exc)
            time.sleep(delay)
    raise RuntimeError("Cassandra is not available")


class CassandraRepository:
    def __init__(self, session):
        self.session = session
        self.read_cl = ConsistencyLevel.name_to_value[config.CASSANDRA_READ_CONSISTENCY]
        self.write_cl = ConsistencyLevel.name_to_value[config.CASSANDRA_WRITE_CONSISTENCY]
        p = session.prepare
        self._get_inventory = p(
            "SELECT available, reserved, last_event_ts FROM inventory_by_product_zone "
            "WHERE product_id = ? AND zone_id = ?")
        self._get_totals = p(
            "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ?")
        self._get_order = p("SELECT status, items, last_event_ts FROM orders WHERE order_id = ?")
        self._is_processed = p("SELECT event_id FROM processed_events WHERE event_id = ?")

        self._upd_inventory_with_ts = p(
            "UPDATE inventory_by_product_zone SET available = ?, reserved = ?, last_event_ts = ?, "
            "last_event_id = ?, updated_at = ? WHERE product_id = ? AND zone_id = ?")
        self._upd_inventory = p(
            "UPDATE inventory_by_product_zone SET available = ?, reserved = ?, updated_at = ? "
            "WHERE product_id = ? AND zone_id = ?")
        self._upd_zone = p(
            "UPDATE inventory_by_zone SET available = ?, reserved = ?, updated_at = ? "
            "WHERE zone_id = ? AND product_id = ?")
        self._upd_totals = p(
            "UPDATE inventory_by_product SET total_available = ?, total_reserved = ?, updated_at = ? "
            "WHERE product_id = ?")
        self._ins_order = p(
            "INSERT INTO orders (order_id, status, items, last_event_ts, updated_at) VALUES (?, ?, ?, ?, ?)")
        self._ins_history = p(
            "INSERT INTO event_history_by_product (product_id, event_ts, event_id, event_type, zone_id, "
            "to_zone_id, quantity, order_id, supplier_id, schema_version) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
        self._ins_processed = p(
            "INSERT INTO processed_events (event_id, event_type, status, kafka_partition, kafka_offset, "
            "processed_at) VALUES (?, ?, ?, ?, ?, ?)")

    # ----------------------------------------------------------------- reads
    def _read(self, stmt, params):
        try:
            # consistency чтения берётся из профиля по умолчанию (CASSANDRA_READ_CONSISTENCY)
            return self.session.execute(stmt, params).one()
        except Exception:
            metrics.CASSANDRA_READ_ERRORS.inc()
            raise

    def is_processed(self, event_id: str) -> bool:
        return self._read(self._is_processed, (event_id,)) is not None

    def get_inventory(self, product_id: str, zone_id: str) -> InventoryRow:
        row = self._read(self._get_inventory, (product_id, zone_id))
        if row is None:
            return InventoryRow(product_id, zone_id)
        return InventoryRow(product_id, zone_id, row.available or 0, row.reserved or 0,
                            _utc(row.last_event_ts), exists=True)

    def get_totals(self, product_id: str) -> ProductTotals:
        row = self._read(self._get_totals, (product_id,))
        if row is None:
            return ProductTotals(product_id)
        return ProductTotals(product_id, row.total_available or 0, row.total_reserved or 0)

    def get_order(self, order_id: str):
        row = self._read(self._get_order, (order_id,))
        if row is None:
            return None
        return Order(order_id, row.status, [tuple(i) for i in (row.items or [])], _utc(row.last_event_ts))

    # ---------------------------------------------------------------- writes
    def _processed_params(self, m: ProcessedMark):
        return (m.event_id, m.event_type, m.status, m.meta.partition, m.meta.offset, _now())

    def mark(self, m: ProcessedMark) -> None:
        stmt = self._ins_processed.bind(self._processed_params(m))
        stmt.consistency_level = self.write_cl
        self._write(stmt)

    def apply(self, plan: WritePlan) -> None:
        """Все изменения одного события — в одном LOGGED BATCH.

        Logged batch гарантирует: если хоть одна мутация применилась, применятся все
        (координатор сначала пишет batch в batchlog на других нодах и при сбое доигрывает его).
        Изоляции между партициями он не даёт, но частичного обновления таблиц не будет.
        """
        now = _now()
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=self.write_cl)
        for w in plan.inventory:
            if w.event_ts is not None:
                batch.add(self._upd_inventory_with_ts,
                          (w.available, w.reserved, w.event_ts, w.event_id, now, w.product_id, w.zone_id))
            else:
                batch.add(self._upd_inventory, (w.available, w.reserved, now, w.product_id, w.zone_id))
            batch.add(self._upd_zone, (w.available, w.reserved, now, w.zone_id, w.product_id))
        for t in plan.totals:
            batch.add(self._upd_totals, (t.total_available, t.total_reserved, now, t.product_id))
        for h in plan.history:
            batch.add(self._ins_history, (h.product_id, h.event_ts, h.event_id, h.event_type, h.zone_id,
                                          h.to_zone_id, h.quantity, h.order_id, h.supplier_id,
                                          h.schema_version))
        if plan.order is not None:
            o = plan.order
            batch.add(self._ins_order, (o.order_id, o.status, o.items, o.last_event_ts, now))
        batch.add(self._ins_processed, self._processed_params(plan.processed))
        self._write(batch)

    def _write(self, statement) -> None:
        try:
            self.session.execute(statement)
        except Exception:
            metrics.CASSANDRA_WRITE_ERRORS.inc()
            raise

    def ping(self) -> bool:
        try:
            self.session.execute("SELECT release_version FROM system.local", timeout=2)
            return True
        except Exception:
            return False
