"""Тесты бизнес-логики без Kafka и Cassandra: репозиторий подменён словарями в памяти."""
import copy
import io
import json
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import fastavro
import pytest

from app import migrations
from app.model import APPLIED, DUPLICATE, IGNORED_OUT_OF_ORDER, InventoryRow, KafkaMeta, ProductTotals
from app.processor import Processor
from app.schemas import upgrade
from app.validation import BusinessError, ValidationError

SCHEMAS = Path(__file__).resolve().parents[2] / "schemas"
META = KafkaMeta(0, 0)
T0 = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)


class FakeRepo:
    """Повторяет поведение CassandraRepository; apply() атомарен, как LOGGED BATCH."""

    def __init__(self):
        self.inv, self.by_zone, self.totals, self.orders = {}, {}, {}, {}
        self.processed, self.history = {}, []
        self.fail_next_apply = False

    def is_processed(self, event_id):
        return event_id in self.processed

    def get_inventory(self, p, z):
        return copy.copy(self.inv.get((p, z), InventoryRow(p, z)))

    def get_totals(self, p):
        return copy.copy(self.totals.get(p, ProductTotals(p)))

    def get_order(self, order_id):
        return copy.deepcopy(self.orders.get(order_id))

    def mark(self, m):
        self.processed[m.event_id] = m.status

    def apply(self, plan):
        if self.fail_next_apply:
            self.fail_next_apply = False
            raise TimeoutError("write timeout")
        for w in plan.inventory:
            old = self.inv.get((w.product_id, w.zone_id))
            ts = w.event_ts if w.event_ts is not None else (old.last_event_ts if old else None)
            self.inv[(w.product_id, w.zone_id)] = InventoryRow(w.product_id, w.zone_id, w.available,
                                                               w.reserved, ts, True)
            self.by_zone[(w.zone_id, w.product_id)] = (w.available, w.reserved)
        for t in plan.totals:
            self.totals[t.product_id] = t
        if plan.order:
            self.orders[plan.order.order_id] = plan.order
        self.history.extend(plan.history)
        self.processed[plan.processed.event_id] = plan.processed.status


def ev(event_type, ts=None, **fields):
    return {"event_id": str(uuid.uuid4()), "event_type": event_type, "event_timestamp": ts or T0, **fields}


@pytest.fixture
def setup():
    repo = FakeRepo()
    return repo, Processor(repo)


def stock(repo, p, z):
    r = repo.inv[(p, z)]
    return r.available, r.reserved


def test_scenario_1_full_cycle(setup):
    repo, proc = setup
    t = lambda m: T0 + timedelta(minutes=m)
    proc.process(ev("PRODUCT_RECEIVED", t(0), product_id="SKU-001", zone_id="ZONE-A", quantity=100), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (100, 0)
    assert repo.totals["SKU-001"].total_available == 100
    proc.process(ev("PRODUCT_RESERVED", t(1), product_id="SKU-001", zone_id="ZONE-A", quantity=30), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (70, 30)
    proc.process(ev("PRODUCT_MOVED", t(2), product_id="SKU-001", from_zone_id="ZONE-A",
                    to_zone_id="ZONE-B", quantity=20), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (50, 30)
    assert stock(repo, "SKU-001", "ZONE-B") == (20, 0)
    proc.process(ev("PRODUCT_SHIPPED", t(3), product_id="SKU-001", zone_id="ZONE-A", quantity=10), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (40, 30)
    proc.process(ev("ORDER_CREATED", t(4), order_id="ORD-1",
                    items=[{"product_id": "SKU-001", "zone_id": "ZONE-A", "quantity": 15}]), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (25, 45)
    assert repo.orders["ORD-1"].status == "CREATED"
    proc.process(ev("ORDER_COMPLETED", t(5), order_id="ORD-1"), META)
    assert stock(repo, "SKU-001", "ZONE-A") == (25, 30)
    assert repo.orders["ORD-1"].status == "COMPLETED"
    # агрегат = сумма по зонам
    assert repo.totals["SKU-001"].total_available == 25 + 20
    assert repo.totals["SKU-001"].total_reserved == 30
    # денормализованная таблица по зонам совпадает
    assert repo.by_zone[("ZONE-A", "SKU-001")] == (25, 30)


def test_scenario_2_duplicate_is_ignored(setup):
    repo, proc = setup
    e = ev("PRODUCT_RECEIVED", product_id="SKU-002", zone_id="ZONE-A", quantity=50)
    assert proc.process(e, META) == APPLIED
    assert proc.process(dict(e), META) == DUPLICATE
    assert stock(repo, "SKU-002", "ZONE-A") == (50, 0)


def test_scenario_4_out_of_order(setup):
    repo, proc = setup
    proc.process(ev("PRODUCT_RECEIVED", T0, product_id="SKU-004", zone_id="ZONE-A", quantity=100), META)
    proc.process(ev("PRODUCT_SHIPPED", T0 + timedelta(minutes=5), product_id="SKU-004",
                    zone_id="ZONE-A", quantity=20), META)
    late = ev("PRODUCT_RECEIVED", T0 + timedelta(minutes=2), product_id="SKU-004", zone_id="ZONE-A", quantity=50)
    assert proc.process(late, META) == IGNORED_OUT_OF_ORDER
    assert stock(repo, "SKU-004", "ZONE-A") == (80, 0)
    assert repo.processed[late["event_id"]] == IGNORED_OUT_OF_ORDER


def test_moved_is_ignored_if_any_zone_is_newer(setup):
    repo, proc = setup
    proc.process(ev("PRODUCT_RECEIVED", T0, product_id="P", zone_id="A", quantity=10), META)
    proc.process(ev("PRODUCT_RECEIVED", T0 + timedelta(minutes=10), product_id="P", zone_id="B", quantity=1), META)
    moved = ev("PRODUCT_MOVED", T0 + timedelta(minutes=5), product_id="P", from_zone_id="A",
               to_zone_id="B", quantity=5)
    assert proc.process(moved, META) == IGNORED_OUT_OF_ORDER
    assert stock(repo, "P", "A") == (10, 0) and stock(repo, "P", "B") == (1, 0)


@pytest.mark.parametrize("bad", [
    ev("PRODUCT_SHIPPED", product_id="SKU-005", zone_id="ZONE-A", quantity=-5),
    ev("PRODUCT_RECEIVED", product_id="", zone_id="ZONE-A", quantity=1),
    ev("PRODUCT_MOVED", product_id="P", from_zone_id="A", to_zone_id="A", quantity=1),
    ev("ORDER_CREATED", order_id="O", items=[]),
    ev("SOMETHING_ELSE"),
])
def test_invalid_events_raise_validation_error(setup, bad):
    _, proc = setup
    with pytest.raises(ValidationError):
        proc.process(bad, META)


def test_insufficient_stock_is_business_error_and_changes_nothing(setup):
    repo, proc = setup
    proc.process(ev("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=5), META)
    with pytest.raises(BusinessError) as exc:
        proc.process(ev("PRODUCT_SHIPPED", T0 + timedelta(minutes=1), product_id="P", zone_id="A",
                        quantity=6), META)
    assert exc.value.code == "INSUFFICIENT_STOCK"
    assert stock(repo, "P", "A") == (5, 0)


def test_order_completed_without_order(setup):
    _, proc = setup
    with pytest.raises(BusinessError) as exc:
        proc.process(ev("ORDER_COMPLETED", order_id="NOPE"), META)
    assert exc.value.code == "ORDER_NOT_FOUND"


def test_inventory_counted_sets_value_and_fixes_total(setup):
    repo, proc = setup
    proc.process(ev("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=10), META)
    proc.process(ev("PRODUCT_RECEIVED", product_id="P", zone_id="B", quantity=7), META)
    proc.process(ev("INVENTORY_COUNTED", T0 + timedelta(minutes=1), product_id="P", zone_id="A",
                    counted_quantity=4), META)
    assert stock(repo, "P", "A") == (4, 0)
    assert repo.totals["P"].total_available == 11


def test_failed_write_then_retry_applies_once(setup):
    """Ретрай после ошибки записи: состояние не удваивается (абсолютные значения + event_id)."""
    repo, proc = setup
    e = ev("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=10)
    repo.fail_next_apply = True
    with pytest.raises(TimeoutError):
        proc.process(e, META)
    assert proc.process(e, META) == APPLIED
    assert proc.process(e, META) == DUPLICATE
    assert stock(repo, "P", "A") == (10, 0)


# --------------------------------------------------------------- Avro / schema evolution
def _load(name):
    return fastavro.parse_schema(json.loads((SCHEMAS / name).read_text(encoding="utf-8")))


def _roundtrip(writer, record, reader=None):
    buf = io.BytesIO()
    fastavro.schemaless_writer(buf, writer, record)
    buf.seek(0)
    return fastavro.schemaless_reader(buf, writer, reader)


def test_all_schemas_parse_and_roundtrip():
    sample = {"event_id": "1", "event_type": "X", "event_timestamp": T0, "product_id": "P", "zone_id": "A",
              "from_zone_id": "A", "to_zone_id": "B", "quantity": 1, "counted_quantity": 1, "order_id": "O",
              "items": [{"product_id": "P", "zone_id": "A", "quantity": 1}]}
    for path in SCHEMAS.glob("*.avsc"):
        schema = _load(path.name)
        record = {f["name"]: sample.get(f["name"]) for f in schema["fields"]}
        assert _roundtrip(schema, record)["event_timestamp"] == T0


def test_v1_and_v2_are_handled():
    v1, v2 = _load("product_received.avsc"), _load("product_received_v2.avsc")
    base = {"event_id": "1", "event_type": "PRODUCT_RECEIVED", "event_timestamp": T0,
            "product_id": "P", "zone_id": "A", "quantity": 3}
    # consumer читает по схеме писателя: у v1 поля нет -> upgrade() ставит None
    got_v1 = upgrade(_roundtrip(v1, base), "com.warehouse.events.ProductReceived", 1)
    got_v2 = upgrade(_roundtrip(v2, {**base, "supplier_id": "SUP-001"}),
                     "com.warehouse.events.ProductReceived", 2)
    assert got_v1["supplier_id"] is None and got_v2["supplier_id"] == "SUP-001"
    # BACKWARD: читатель с v2 читает данные, записанные v1
    assert _roundtrip(v1, base, reader=v2)["supplier_id"] is None


def test_supplier_id_reaches_history(setup):
    repo, proc = setup
    e = upgrade(ev("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=1, supplier_id="SUP-001"),
                "com.warehouse.events.ProductReceived", 2)
    proc.process(e, META, schema_version=2)
    assert repo.history[-1].supplier_id == "SUP-001" and repo.history[-1].schema_version == 2


def test_migration_files_split_into_statements():
    files = sorted(migrations.MIGRATIONS_DIR.glob("*.cql"))
    assert [f.name[:2] for f in files] == ["V1", "V2"]
    stmts = migrations._statements(files[0].read_text(encoding="utf-8"))
    assert len(stmts) == 6 and all(s.upper().startswith("CREATE TABLE") for s in stmts)
    assert "--" not in " ".join(stmts)
