"""Проверка события до обработки. Невалидное событие уходит в DLQ, а не роняет consumer."""
from datetime import datetime


class ProcessingError(Exception):
    """Ошибка, которую бесполезно повторять: событие отправляется в DLQ."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


class ValidationError(ProcessingError):
    def __init__(self, message: str):
        super().__init__("VALIDATION_ERROR", message)


class BusinessError(ProcessingError):
    """Событие корректно по формату, но нарушает правила склада (например, остатка не хватает)."""


PRODUCT_EVENTS = {
    "PRODUCT_RECEIVED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_SHIPPED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_MOVED": ("product_id", "from_zone_id", "to_zone_id", "quantity"),
    "PRODUCT_RESERVED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_RELEASED": ("product_id", "zone_id", "quantity"),
    "INVENTORY_COUNTED": ("product_id", "zone_id", "counted_quantity"),
}
ORDER_EVENTS = {
    "ORDER_CREATED": ("order_id", "items"),
    "ORDER_COMPLETED": ("order_id",),
}
ALL_EVENTS = {**PRODUCT_EVENTS, **ORDER_EVENTS}


def _require_text(event: dict, name: str) -> None:
    value = event.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"Field '{name}' is required and must be a non-empty string")


def _require_positive(value, name: str) -> None:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValidationError(f"Invalid {name}: {value!r} (must be positive)")


def validate(event: dict) -> None:
    _require_text(event, "event_id")
    event_type = event.get("event_type")
    if event_type not in ALL_EVENTS:
        raise ValidationError(f"Unknown event_type: {event_type!r}")
    if not isinstance(event.get("event_timestamp"), datetime):
        raise ValidationError("Field 'event_timestamp' is required")

    for name in ALL_EVENTS[event_type]:
        if name in ("quantity",):
            _require_positive(event.get(name), name)
        elif name == "counted_quantity":
            value = event.get(name)
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValidationError(f"Invalid counted_quantity: {value!r} (must be >= 0)")
        elif name == "items":
            items = event.get("items")
            if not isinstance(items, list) or not items:
                raise ValidationError("Order must contain at least one item")
            for item in items:
                _require_text(item, "product_id")
                _require_text(item, "zone_id")
                _require_positive(item.get("quantity"), "item quantity")
        else:
            _require_text(event, name)

    if event_type == "PRODUCT_MOVED" and event["from_zone_id"] == event["to_zone_id"]:
        raise ValidationError("from_zone_id and to_zone_id must differ")
