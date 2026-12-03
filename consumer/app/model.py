"""Структуры данных, которыми обмениваются обработчик событий и репозиторий."""
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

# Статусы в processed_events
APPLIED = "APPLIED"
DUPLICATE = "DUPLICATE"  # в таблицу не пишется, только результат обработки
IGNORED_OUT_OF_ORDER = "IGNORED_OUT_OF_ORDER"
SENT_TO_DLQ = "DLQ"

ORDER_CREATED = "CREATED"
ORDER_COMPLETED = "COMPLETED"


@dataclass(frozen=True)
class KafkaMeta:
    partition: int
    offset: int


@dataclass
class InventoryRow:
    product_id: str
    zone_id: str
    available: int = 0
    reserved: int = 0
    last_event_ts: Optional[datetime] = None
    exists: bool = False


@dataclass
class ProductTotals:
    product_id: str
    total_available: int = 0
    total_reserved: int = 0


@dataclass
class Order:
    order_id: str
    status: str
    items: list  # [(product_id, zone_id, quantity)]
    last_event_ts: Optional[datetime] = None


@dataclass
class InventoryWrite:
    product_id: str
    zone_id: str
    available: int
    reserved: int
    # None -> не трогать last_event_ts (события заказов, см. README)
    event_ts: Optional[datetime] = None
    event_id: Optional[str] = None


@dataclass
class HistoryWrite:
    product_id: str
    event_ts: datetime
    event_id: str
    event_type: str
    zone_id: Optional[str]
    to_zone_id: Optional[str]
    quantity: Optional[int]
    order_id: Optional[str]
    supplier_id: Optional[str]
    schema_version: Optional[int]


@dataclass
class ProcessedMark:
    event_id: str
    event_type: str
    status: str
    meta: KafkaMeta


@dataclass
class WritePlan:
    """Всё, что одно событие меняет в Cassandra. Применяется одним LOGGED BATCH."""
    processed: ProcessedMark
    inventory: list = field(default_factory=list)       # [InventoryWrite]
    totals: list = field(default_factory=list)          # [ProductTotals]
    history: list = field(default_factory=list)         # [HistoryWrite]
    order: Optional[Order] = None
