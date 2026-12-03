"""WMS Service (producer): отправляет складские события в Kafka в формате Avro + Schema Registry.

Примеры:
  python producer.py send PRODUCT_RECEIVED --product SKU-001 --zone ZONE-A --qty 100
  python producer.py send PRODUCT_MOVED --product SKU-001 --zone ZONE-A --to-zone ZONE-B --qty 20
  python producer.py send ORDER_CREATED --order ORD-1 --item SKU-001:ZONE-A:15
  python producer.py send PRODUCT_RECEIVED ... --supplier SUP-001     # схема v2
  python producer.py invalid --kind negative                          # уйдёт в DLQ
  python producer.py scenario 1
  python producer.py schemas register | check-v2 | list
  python producer.py generate --count 500 --rate 50
"""
import argparse
import json
import os
import random
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient, topic_record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
SCHEMAS = Path(os.getenv("SCHEMAS_DIR", Path(__file__).resolve().parent / "schemas"))

SCHEMA_FILES = {
    "PRODUCT_RECEIVED": "product_received.avsc",
    "PRODUCT_SHIPPED": "product_shipped.avsc",
    "PRODUCT_MOVED": "product_moved.avsc",
    "PRODUCT_RESERVED": "product_reserved.avsc",
    "PRODUCT_RELEASED": "product_released.avsc",
    "INVENTORY_COUNTED": "inventory_counted.avsc",
    "ORDER_CREATED": "order_created.avsc",
    "ORDER_COMPLETED": "order_completed.avsc",
}
V2_FILE = "product_received_v2.avsc"


def subject_for(schema_file: str) -> str:
    data = json.loads((SCHEMAS / schema_file).read_text(encoding="utf-8"))
    return f"{TOPIC}-{data['namespace']}.{data['name']}"


class Wms:
    def __init__(self):
        self.registry = SchemaRegistryClient({"url": REGISTRY})
        self.producer = Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all",
                                  "enable.idempotence": True})
        self._serializers = {}

    def _serializer(self, schema_file: str) -> AvroSerializer:
        if schema_file not in self._serializers:
            self._serializers[schema_file] = AvroSerializer(
                self.registry, (SCHEMAS / schema_file).read_text(encoding="utf-8"),
                conf={"subject.name.strategy": topic_record_subject_name_strategy,
                      "auto.register.schemas": True})
        return self._serializers[schema_file]

    def send(self, event: dict, schema_file: str | None = None) -> dict:
        schema_file = schema_file or SCHEMA_FILES[event["event_type"]]
        value = self._serializer(schema_file)(event, SerializationContext(TOPIC, MessageField.VALUE))
        key = event.get("product_id") or event.get("order_id")
        self._produce(key, value)
        shown = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in event.items()}
        print(f"-> {event['event_type']} ({schema_file}) {json.dumps(shown, ensure_ascii=False)}")
        return event

    def send_raw(self, key: str, value: bytes):
        self._produce(key, value)
        print(f"-> raw bytes ({len(value)} bytes), key={key}")

    def _produce(self, key, value):
        errors = []
        self.producer.produce(TOPIC, key=key.encode() if key else None, value=value,
                              on_delivery=lambda err, msg: errors.append(err) if err else None)
        self.producer.flush(10)
        if errors:
            raise RuntimeError(f"delivery failed: {errors}")


# ------------------------------------------------------------------ helpers
def parse_ts(value: str | None) -> datetime:
    now = datetime.now(timezone.utc)
    if not value:
        return now
    if len(value) <= 8 and ":" in value:  # "12:05" или "12:05:30" -> сегодня, UTC
        parts = [int(p) for p in value.split(":")] + [0]
        return now.replace(hour=parts[0], minute=parts[1], second=parts[2], microsecond=0)
    ts = datetime.fromisoformat(value)
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def make_event(event_type, *, product=None, zone=None, to_zone=None, qty=None, counted=None,
               order=None, items=None, supplier=None, event_id=None, ts=None) -> dict:
    e = {"event_id": event_id or str(uuid.uuid4()), "event_type": event_type,
         "event_timestamp": ts or datetime.now(timezone.utc)}
    if event_type == "PRODUCT_MOVED":
        e.update(product_id=product, from_zone_id=zone, to_zone_id=to_zone, quantity=qty)
    elif event_type == "INVENTORY_COUNTED":
        e.update(product_id=product, zone_id=zone, counted_quantity=counted)
    elif event_type == "ORDER_CREATED":
        e.update(order_id=order, items=[{"product_id": p, "zone_id": z, "quantity": q} for p, z, q in items])
    elif event_type == "ORDER_COMPLETED":
        e.update(order_id=order)
    else:
        e.update(product_id=product, zone_id=zone, quantity=qty)
        if event_type in ("PRODUCT_RESERVED", "PRODUCT_RELEASED"):
            e["order_id"] = order
        if event_type == "PRODUCT_RECEIVED" and supplier is not None:
            e["supplier_id"] = supplier
    return e


def cql(query: str):
    print(f"   проверка: ./scripts/cql.sh \"{query}\"")


def pause(seconds=1.5):
    time.sleep(seconds)  # даём consumer обработать, чтобы вывод шёл по порядку


# ---------------------------------------------------------------- scenarios
def scenario(wms: Wms, number: int):
    base = datetime.now(timezone.utc).replace(microsecond=0)
    if number == 1:
        print("Сценарий 1: базовый цикл склада")
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-001", zone="ZONE-A", qty=100)); pause()
        cql("SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'")
        cql("SELECT * FROM inventory_by_product WHERE product_id='SKU-001'")
        wms.send(make_event("PRODUCT_RESERVED", product="SKU-001", zone="ZONE-A", qty=30)); pause()
        wms.send(make_event("PRODUCT_MOVED", product="SKU-001", zone="ZONE-A", to_zone="ZONE-B", qty=20)); pause()
        wms.send(make_event("PRODUCT_SHIPPED", product="SKU-001", zone="ZONE-A", qty=10)); pause()
        order_id = f"ORD-{uuid.uuid4().hex[:6].upper()}"
        wms.send(make_event("ORDER_CREATED", order=order_id, items=[("SKU-001", "ZONE-A", 15)])); pause()
        cql(f"SELECT * FROM orders WHERE order_id='{order_id}'")
        wms.send(make_event("ORDER_COMPLETED", order=order_id)); pause()
        cql("SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A'")
        print("Ожидаемо при первом запуске на пустой базе: ZONE-A available=25 reserved=30, ZONE-B available=20")
    elif number == 2:
        print("Сценарий 2: идемпотентность")
        event = make_event("PRODUCT_RECEIVED", product="SKU-002", zone="ZONE-A", qty=50)
        wms.send(event); pause()
        print("   повторно то же событие, тот же event_id:")
        wms.send(event); pause()
        cql("SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'")
        cql(f"SELECT * FROM processed_events WHERE event_id='{event['event_id']}'")
        print("Ожидаемо: available=50 (не 100); в логах consumer второй раз result=DUPLICATE")
    elif number == 3:
        print("Сценарий 3: консистентность денормализованных таблиц")
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-003", zone="ZONE-A", qty=100)); pause()
        cql("SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A'")
        cql("SELECT * FROM inventory_by_product WHERE product_id='SKU-003'")
        cql("SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A' AND product_id='SKU-003'")
    elif number == 4:
        print("Сценарий 4: события вне порядка (время = сейчас, +5 мин, +2 мин)")
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-004", zone="ZONE-A", qty=100, ts=base)); pause()
        wms.send(make_event("PRODUCT_SHIPPED", product="SKU-004", zone="ZONE-A", qty=20,
                            ts=base + timedelta(minutes=5))); pause()
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-004", zone="ZONE-A", qty=50,
                            ts=base + timedelta(minutes=2))); pause()
        cql("SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'")
        print("Ожидаемо: +80 к прежнему остатку (третье событие IGNORED_OUT_OF_ORDER)")
    elif number == 5:
        print("Сценарий 5: Dead Letter Queue")
        wms.send(make_event("PRODUCT_SHIPPED", product="SKU-005", zone="ZONE-A", qty=-5)); pause()
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-005", zone="ZONE-A", qty=10)); pause()
        print("   проверка DLQ: ./scripts/dlq.sh")
        cql("SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-005' AND zone_id='ZONE-A'")
    elif number == 6:
        print("Сценарий 6 (шаги отправки): кластер Cassandra")
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-006", zone="ZONE-A", qty=200)); pause()
        print("   теперь: docker stop cassandra-2, затем: python producer.py send PRODUCT_SHIPPED "
              "--product SKU-006 --zone ZONE-A --qty 50")
    elif number == 8:
        print("Сценарий 8: schema evolution (v1 и v2 в одном топике)")
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-008", zone="ZONE-A", qty=10)); pause()
        wms.send(make_event("PRODUCT_RECEIVED", product="SKU-008", zone="ZONE-A", qty=5,
                            supplier="SUP-001"), V2_FILE); pause()
        cql("SELECT event_type, quantity, supplier_id, schema_version FROM event_history_by_product "
            "WHERE product_id='SKU-008'")
        print("   версии схемы: python producer.py schemas list")
    else:
        sys.exit(f"нет сценария {number}; есть 1, 2, 3, 4, 5, 6, 8 (7 — см. README)")


# ------------------------------------------------------------------- schemas
def schemas_cmd(wms: Wms, action: str):
    reg = wms.registry
    if action == "register":
        for event_type, file in SCHEMA_FILES.items():
            subject = subject_for(file)
            schema_id = reg.register_schema(subject, Schema((SCHEMAS / file).read_text(encoding="utf-8"), "AVRO"))
            reg.set_compatibility(subject, "BACKWARD")
            print(f"{subject}: id={schema_id}, compatibility=BACKWARD")
    elif action == "check-v2":
        subject = subject_for(V2_FILE)
        schema = Schema((SCHEMAS / V2_FILE).read_text(encoding="utf-8"), "AVRO")
        compatible = reg.test_compatibility(subject, schema)
        print(f"{subject}: v2 совместима с последней версией (BACKWARD) = {compatible}")
        if compatible:
            schema_id = reg.register_schema(subject, schema)
            print(f"зарегистрирована, id={schema_id}, версии: {reg.get_versions(subject)}")
    elif action == "list":
        for subject in sorted(reg.get_subjects()):
            versions = reg.get_versions(subject)
            print(f"{subject}: версии {versions}")
            for v in versions:
                fields = [f["name"] for f in json.loads(reg.get_version(subject, v).schema.schema_str)["fields"]]
                print(f"   v{v}: {', '.join(fields)}")


# ------------------------------------------------------------------ generate
def generate(wms: Wms, count: int, rate: float):
    products = [f"GEN-{i:03d}" for i in range(1, 21)]
    zones = ["ZONE-A", "ZONE-B", "ZONE-C"]
    for i in range(count):
        product, zone = random.choice(products), random.choice(zones)
        if random.random() < 0.8:
            e = make_event("PRODUCT_RECEIVED", product=product, zone=zone, qty=random.randint(1, 20))
        else:
            e = make_event("INVENTORY_COUNTED", product=product, zone=zone, counted=random.randint(50, 100))
        value = wms._serializer(SCHEMA_FILES[e["event_type"]])(e, SerializationContext(TOPIC, MessageField.VALUE))
        wms.producer.produce(TOPIC, key=product.encode(), value=value)
        wms.producer.poll(0)
        time.sleep(1 / rate)
    wms.producer.flush(30)
    print(f"отправлено {count} событий")


def main():
    p = argparse.ArgumentParser(description="WMS producer")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("send")
    s.add_argument("event_type", choices=list(SCHEMA_FILES))
    s.add_argument("--product"); s.add_argument("--zone"); s.add_argument("--to-zone")
    s.add_argument("--qty", type=int); s.add_argument("--counted", type=int)
    s.add_argument("--order"); s.add_argument("--item", action="append", default=[],
                                              help="PRODUCT:ZONE:QTY, можно несколько")
    s.add_argument("--supplier", help="только для PRODUCT_RECEIVED: отправить по схеме v2")
    s.add_argument("--event-id", help="задать event_id (для проверки дубликатов)")
    s.add_argument("--ts", help="время события: 12:05 (сегодня, UTC) или ISO-8601")

    i = sub.add_parser("invalid")
    i.add_argument("--kind", choices=["negative", "garbage"], default="negative")

    sc = sub.add_parser("scenario"); sc.add_argument("number", type=int)
    sm = sub.add_parser("schemas"); sm.add_argument("action", choices=["register", "check-v2", "list"])
    g = sub.add_parser("generate")
    g.add_argument("--count", type=int, default=300); g.add_argument("--rate", type=float, default=30)

    args = p.parse_args()
    wms = Wms()
    if args.cmd == "send":
        items = [(a.split(":")[0], a.split(":")[1], int(a.split(":")[2])) for a in args.item]
        e = make_event(args.event_type, product=args.product, zone=args.zone, to_zone=args.to_zone,
                       qty=args.qty, counted=args.counted, order=args.order, items=items,
                       supplier=args.supplier, event_id=args.event_id, ts=parse_ts(args.ts))
        wms.send(e, V2_FILE if args.supplier is not None else None)
    elif args.cmd == "invalid":
        if args.kind == "negative":
            wms.send(make_event("PRODUCT_SHIPPED", product="SKU-005", zone="ZONE-A", qty=-5))
        else:
            wms.send_raw("SKU-005", b"this is not avro")
    elif args.cmd == "scenario":
        scenario(wms, args.number)
    elif args.cmd == "schemas":
        schemas_cmd(wms, args.action)
    elif args.cmd == "generate":
        generate(wms, args.count, args.rate)


if __name__ == "__main__":
    main()
