"""Десериализация Avro через Schema Registry и явная обработка версий схем.

Формат сообщения Confluent: [0x00][4 байта schema_id][Avro-данные].
Consumer читает данные по схеме писателя (writer schema) из Schema Registry, поэтому
v1-событие приходит без поля supplier_id, а v2 — с ним. Функция upgrade() приводит
оба варианта к одной форме, которую понимает обработчик.
"""
import json
import logging
import struct

from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

log = logging.getLogger(__name__)


class EventDecoder:
    def __init__(self, url: str, topic: str):
        self.client = SchemaRegistryClient({"url": url})
        self.deserializer = AvroDeserializer(self.client)
        self.topic = topic
        self._info = {}  # schema_id -> (record_name, version)

    def decode(self, raw: bytes):
        if not raw or len(raw) < 5 or raw[0] != 0:
            raise ValueError("Message is not in Schema Registry Avro format (magic byte / length)")
        event = self.deserializer(raw, SerializationContext(self.topic, MessageField.VALUE))
        if not isinstance(event, dict):
            raise ValueError("Empty Avro payload")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        record_name, version = self._schema_info(schema_id)
        return upgrade(event, record_name, version), record_name, version

    def ping(self) -> bool:
        try:
            self.client.get_subjects()
            return True
        except Exception:
            return False

    def _schema_info(self, schema_id: int):
        if schema_id not in self._info:
            schema = self.client.get_schema(schema_id)
            parsed = json.loads(schema.schema_str)
            name = f"{parsed['namespace']}.{parsed['name']}" if parsed.get("namespace") else parsed["name"]
            try:
                # subject по TopicRecordNameStrategy: <topic>-<полное имя record>
                version = self.client.lookup_schema(f"{self.topic}-{name}", schema).version
            except Exception as exc:
                log.warning("cannot resolve version for schema id %s: %s", schema_id, exc)
                version = None
            self._info[schema_id] = (name, version)
        return self._info[schema_id]


def upgrade(event: dict, record_name: str, version) -> dict:
    """Явная логика версий: приводим события всех версий к последней форме."""
    if record_name.endswith(".ProductReceived"):
        if "supplier_id" in event:
            # v2: поле есть в схеме писателя (может быть null)
            pass
        else:
            # v1: поля не было — значение по умолчанию
            event["supplier_id"] = None
    return event
