"""Отправка проблемных событий в warehouse-events-dlq (JSON, чтобы читать глазами)."""
import base64
import json
from datetime import datetime, timezone

from confluent_kafka import Producer

from . import config


def _json_default(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, bytes):
        return base64.b64encode(value).decode()
    return str(value)


class DlqError(Exception):
    """DLQ не принял сообщение. Offset коммитить нельзя — повторим."""


class DlqPublisher:
    def __init__(self):
        self.producer = Producer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
        })

    def send(self, *, original_event, error_code: str, error_reason: str,
             partition: int, offset: int, key: bytes | None) -> dict:
        payload = {
            "original_event": original_event,
            "error_reason": error_reason,
            "error_code": error_code,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": {"topic": config.KAFKA_TOPIC, "partition": partition, "offset": offset},
        }
        errors = []
        self.producer.produce(
            config.KAFKA_DLQ_TOPIC, key=key,
            value=json.dumps(payload, default=_json_default, ensure_ascii=False).encode(),
            on_delivery=lambda err, msg: errors.append(err) if err else None)
        # Синхронно ждём подтверждения: offset исходного события коммитится только после него
        remaining = self.producer.flush(10)
        if remaining or errors:
            raise DlqError(f"DLQ delivery failed: {errors or 'timeout'}")
        return payload

    def close(self):
        self.producer.flush(5)
