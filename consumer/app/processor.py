"""Бизнес-логика: как событие меняет состояние склада.

Порядок шагов для каждого события:
  1. validate            — формат и значения (ошибка -> DLQ)
  2. проверка event_id   — уже обработано? -> пропуск (идемпотентность)
  3. чтение состояния    — текущие строки остатков / заказ
  4. проверка порядка    — событие старше последнего применённого? -> игнор
  5. расчёт              — новые АБСОЛЮТНЫЕ значения (не инкременты)
  6. запись              — один LOGGED BATCH: все таблицы + отметка в processed_events

Почему абсолютные значения: если batch повторится (ретрай после таймаута, replay batchlog),
повторная запись тех же чисел ничего не ломает. Инкремент (counter += 10) так не умеет.
"""
from collections import OrderedDict

from .model import (
    APPLIED, DUPLICATE, IGNORED_OUT_OF_ORDER, ORDER_COMPLETED, ORDER_CREATED,
    HistoryWrite, InventoryWrite, KafkaMeta, Order, ProcessedMark, ProductTotals, WritePlan,
)
from .validation import ORDER_EVENTS, BusinessError, validate


class Processor:
    def __init__(self, repo):
        self.repo = repo

    # ------------------------------------------------------------------ public
    def process(self, event: dict, meta: KafkaMeta, schema_version: int | None = None) -> str:
        validate(event)
        if self.repo.is_processed(event["event_id"]):
            return DUPLICATE
        if event["event_type"] in ORDER_EVENTS:
            return self._process_order_event(event, meta, schema_version)
        return self._process_product_event(event, meta, schema_version)

    # --------------------------------------------------------- product events
    def _process_product_event(self, event, meta, schema_version) -> str:
        etype = event["event_type"]
        product = event["product_id"]
        ts = event["event_timestamp"]

        # (zone, delta_available, delta_reserved)
        if etype == "PRODUCT_RECEIVED":
            changes = [(event["zone_id"], event["quantity"], 0)]
        elif etype == "PRODUCT_SHIPPED":
            changes = [(event["zone_id"], -event["quantity"], 0)]
        elif etype == "PRODUCT_MOVED":
            changes = [(event["from_zone_id"], -event["quantity"], 0),
                       (event["to_zone_id"], event["quantity"], 0)]
        elif etype == "PRODUCT_RESERVED":
            changes = [(event["zone_id"], -event["quantity"], event["quantity"])]
        elif etype == "PRODUCT_RELEASED":
            changes = [(event["zone_id"], event["quantity"], -event["quantity"])]
        elif etype == "INVENTORY_COUNTED":
            changes = [(event["zone_id"], None, 0)]  # None = «установить», см. ниже
        else:  # pragma: no cover - validate() не пропустит
            raise BusinessError("UNKNOWN_EVENT", etype)

        rows = {zone: self.repo.get_inventory(product, zone) for zone, _, _ in changes}

        # Защита от событий не по порядку: если хоть одна затронутая строка уже
        # видела более позднее событие, событие целиком игнорируется.
        if any(r.last_event_ts is not None and ts < r.last_event_ts for r in rows.values()):
            self.repo.mark(ProcessedMark(event["event_id"], etype, IGNORED_OUT_OF_ORDER, meta))
            return IGNORED_OUT_OF_ORDER

        writes = []
        delta_total_available = 0
        delta_total_reserved = 0
        for zone, d_avail, d_res in changes:
            row = rows[zone]
            if d_avail is None:  # INVENTORY_COUNTED
                new_available = event["counted_quantity"]
            else:
                new_available = row.available + d_avail
            new_reserved = row.reserved + d_res
            if new_available < 0:
                raise BusinessError(
                    "INSUFFICIENT_STOCK",
                    f"Not enough available {product} in {zone}: "
                    f"have {row.available}, need {-d_avail}")
            if new_reserved < 0:
                raise BusinessError(
                    "INSUFFICIENT_RESERVED",
                    f"Not enough reserved {product} in {zone}: have {row.reserved}, need {-d_res}")
            delta_total_available += new_available - row.available
            delta_total_reserved += new_reserved - row.reserved
            writes.append(InventoryWrite(product, zone, new_available, new_reserved,
                                         event_ts=ts, event_id=event["event_id"]))

        totals = self.repo.get_totals(product)
        totals = ProductTotals(product,
                               totals.total_available + delta_total_available,
                               totals.total_reserved + delta_total_reserved)

        zone_field = event.get("zone_id") or event.get("from_zone_id")
        quantity = event.get("quantity", event.get("counted_quantity"))
        history = HistoryWrite(product, ts, event["event_id"], etype, zone_field,
                               event.get("to_zone_id"), quantity, event.get("order_id"),
                               event.get("supplier_id"), schema_version)

        self.repo.apply(WritePlan(
            processed=ProcessedMark(event["event_id"], etype, APPLIED, meta),
            inventory=writes, totals=[totals], history=[history]))
        return APPLIED

    # ----------------------------------------------------------- order events
    def _process_order_event(self, event, meta, schema_version) -> str:
        etype = event["event_type"]
        order_id = event["order_id"]
        ts = event["event_timestamp"]
        existing = self.repo.get_order(order_id)

        if existing is not None and existing.last_event_ts is not None and ts < existing.last_event_ts:
            self.repo.mark(ProcessedMark(event["event_id"], etype, IGNORED_OUT_OF_ORDER, meta))
            return IGNORED_OUT_OF_ORDER

        if etype == "ORDER_CREATED":
            if existing is not None:
                raise BusinessError("ORDER_ALREADY_EXISTS", f"Order {order_id} already exists")
            items = [(i["product_id"], i["zone_id"], i["quantity"]) for i in event["items"]]
            # резерв: available -= q, reserved += q
            sign_available, sign_reserved = -1, +1
            new_status = ORDER_CREATED
        else:  # ORDER_COMPLETED
            if existing is None:
                raise BusinessError("ORDER_NOT_FOUND", f"Order {order_id} not found")
            if existing.status != ORDER_CREATED:
                raise BusinessError("INVALID_ORDER_STATUS",
                                    f"Order {order_id} is {existing.status}, expected {ORDER_CREATED}")
            items = list(existing.items)
            # отгрузка зарезервированного: reserved -= q, available не меняется
            sign_available, sign_reserved = 0, -1
            new_status = ORDER_COMPLETED

        # одинаковые позиции (товар+зона) складываем
        per_row = OrderedDict()
        for product, zone, qty in items:
            per_row[(product, zone)] = per_row.get((product, zone), 0) + qty

        writes, totals_delta, history = [], OrderedDict(), []
        for (product, zone), qty in per_row.items():
            row = self.repo.get_inventory(product, zone)
            new_available = row.available + sign_available * qty
            new_reserved = row.reserved + sign_reserved * qty
            if new_available < 0:
                raise BusinessError("INSUFFICIENT_STOCK",
                                    f"Not enough available {product} in {zone} for order {order_id}: "
                                    f"have {row.available}, need {qty}")
            if new_reserved < 0:
                raise BusinessError("INSUFFICIENT_RESERVED",
                                    f"Not enough reserved {product} in {zone} for order {order_id}")
            # event_ts=None: события заказов не сдвигают last_event_ts строк остатков (см. README)
            writes.append(InventoryWrite(product, zone, new_available, new_reserved))
            da, dr = totals_delta.get(product, (0, 0))
            totals_delta[product] = (da + sign_available * qty, dr + sign_reserved * qty)
            history.append(HistoryWrite(product, ts, event["event_id"], etype, zone, None, qty,
                                        order_id, None, schema_version))

        totals = []
        for product, (da, dr) in totals_delta.items():
            t = self.repo.get_totals(product)
            totals.append(ProductTotals(product, t.total_available + da, t.total_reserved + dr))

        self.repo.apply(WritePlan(
            processed=ProcessedMark(event["event_id"], etype, APPLIED, meta),
            inventory=writes, totals=totals, history=history,
            order=Order(order_id, new_status, items, ts)))
        return APPLIED
