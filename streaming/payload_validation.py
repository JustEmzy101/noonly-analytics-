import json
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any


BASE_REQUIRED_FIELDS = (
    "schema_version",
    "event_id",
    "producer_id",
    "sequence_number",
    "event_type",
    "customer_id",
    "product_id",
    "product_category",
    "quantity",
    "unit_price",
    "total_amount",
    "event_ts",
)

# Kept for callers that still mean the v1 contract.
REQUIRED_FIELDS = BASE_REQUIRED_FIELDS

V2_REQUIRED_FIELDS = BASE_REQUIRED_FIELDS + (
    "session_id",
    "order_id",
    "customer_segment",
    "country",
    "region",
    "product_brand",
    "discount_amount",
    "tax_amount",
    "shipping_amount",
    "currency",
    "channel",
    "device_type",
    "payment_method",
)

V2_OPTIONAL_FIELDS = (
    "campaign_id",
    "promo_code",
    "original_order_id",
    "refund_amount",
    "return_reason",
    "payment_status",
)

# Refund fields are allowed on v1 as well so refund validation does not depend
# on the schema version.
BASE_OPTIONAL_FIELDS = (
    "original_order_id",
    "refund_amount",
    "return_reason",
    "payment_status",
)
BASE_ALLOWED_FIELDS = BASE_REQUIRED_FIELDS + BASE_OPTIONAL_FIELDS

V2_ALLOWED_FIELDS = V2_REQUIRED_FIELDS + V2_OPTIONAL_FIELDS

# Keep these values in sync with producer/app.py and reference/retail_reference.py.
ALLOWED_EVENT_TYPES = frozenset(
    {"view", "add_to_cart", "checkout", "purchase", "refund"}
)
ALLOWED_PRODUCT_CATEGORIES = frozenset(
    {"books", "electronics", "fashion", "home", "sports"}
)
ALLOWED_CUSTOMER_SEGMENTS = frozenset({"bronze", "silver", "gold", "platinum"})
ALLOWED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "CAD", "AUD", "JPY"})
ALLOWED_CHANNELS = frozenset({"web", "mobile_app", "store", "partner"})
ALLOWED_DEVICE_TYPES = frozenset(
    {"desktop", "mobile", "ios", "android", "pos", "api"}
)
ALLOWED_PAYMENT_METHODS = frozenset(
    {"card", "paypal", "apple_pay", "bank_transfer"}
)

MAX_EVENT_ID_LENGTH = 128
TOTAL_AMOUNT_TOLERANCE = 0.01
CONTROL_CHARACTERS = re.compile(r"[\x00-\x1f\x7f]")
ISO_LIKE_TIMESTAMP = re.compile(
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?"
)


class _DuplicateKeyError(ValueError):
    pass


def _reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise _DuplicateKeyError(key)
        result[key] = value
    return result


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: Any) -> bool:
    return _is_int(value) or isinstance(value, float)


def _non_empty_string(value: Any) -> bool:
    return isinstance(value, str) and value != ""


def _event_ts_reason(
    value: Any,
    now_epoch: int,
    max_future_minutes: int,
    max_age_days: int,
) -> str | None:
    if value is None:
        return "missing_event_ts"
    if not isinstance(value, str):
        return "wrong_type_event_ts"
    if value == "":
        return "empty_event_ts"
    if value.isdigit():
        return "event_ts_epoch_millis"
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return "event_ts_date_only"

    normalized = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        if ISO_LIKE_TIMESTAMP.match(value):
            return "event_ts_invalid_calendar"
        return "unparseable_event_ts"

    if parsed.tzinfo is None:
        return "event_ts_missing_timezone"

    now = datetime.fromtimestamp(now_epoch, tz=timezone.utc)
    parsed = parsed.astimezone(timezone.utc)
    if parsed > now + timedelta(minutes=max_future_minutes):
        return "event_ts_in_future"
    if parsed < now - timedelta(days=max_age_days):
        return "event_ts_too_old"
    return None


def _money_field_reason(
    payload: dict[str, Any],
    field: str,
    allow_zero: bool,
) -> str | None:
    value = payload.get(field)
    if not _is_number(value):
        return f"invalid_{field}"
    if not math.isfinite(value):
        return f"non_finite_{field}"
    if value < 0 or (not allow_zero and value == 0):
        return f"non_positive_{field}" if not allow_zero else f"negative_{field}"
    return None


def _v2_reason(payload: dict[str, Any], is_v2: bool) -> str | None:
    if not is_v2:
        return None

    for field in (
        "session_id",
        "order_id",
        "customer_segment",
        "country",
        "region",
        "product_brand",
        "currency",
        "channel",
        "device_type",
        "payment_method",
    ):
        if not _non_empty_string(payload.get(field)):
            return f"invalid_{field}"

    if payload["customer_segment"] not in ALLOWED_CUSTOMER_SEGMENTS:
        return "unknown_customer_segment"
    if payload["currency"] not in ALLOWED_CURRENCIES:
        return "unknown_currency"
    if payload["channel"] not in ALLOWED_CHANNELS:
        return "unknown_channel"
    if payload["device_type"] not in ALLOWED_DEVICE_TYPES:
        return "unknown_device_type"
    if payload["payment_method"] not in ALLOWED_PAYMENT_METHODS:
        return "unknown_payment_method"

    for field in ("discount_amount", "tax_amount", "shipping_amount"):
        reason = _money_field_reason(payload, field, allow_zero=True)
        if reason is not None:
            return reason

    for field in ("campaign_id", "promo_code", "original_order_id", "return_reason", "payment_status"):
        value = payload.get(field)
        if value is not None and not isinstance(value, str):
            return f"invalid_{field}"

    return None


def _refund_reason(payload: dict[str, Any]) -> str | None:
    """Validate refund fields for any schema version."""
    if payload.get("event_type") != "refund":
        return None

    if not _non_empty_string(payload.get("original_order_id")):
        return "invalid_original_order_id"
    reason = _money_field_reason(payload, "refund_amount", allow_zero=False)
    if reason is not None:
        return reason
    if abs(payload["refund_amount"] - payload["total_amount"]) > TOTAL_AMOUNT_TOLERANCE:
        return "inconsistent_refund_amount"
    return None


def classify_payload(
    raw_value: Any,
    kafka_key: Any,
    now_epoch: int | None = None,
    max_future_minutes: int = 5,
    max_age_days: int = 30,
) -> str | None:
    """Return a rejection reason for an out-of-contract event, or None."""
    if now_epoch is None:
        now_epoch = int(datetime.now(timezone.utc).timestamp())

    if raw_value is None:
        return "null_payload"

    if isinstance(raw_value, memoryview):
        raw_value = raw_value.tobytes()
    elif isinstance(raw_value, bytearray):
        raw_value = bytes(raw_value)
    elif isinstance(raw_value, str):
        raw_value = raw_value.encode("utf-8")
    if not isinstance(raw_value, bytes):
        return "invalid_json"

    if raw_value == b"":
        return "empty_payload"
    if raw_value.startswith(b"\xef\xbb\xbf"):
        return "utf8_bom"

    try:
        text = raw_value.decode("utf-8")
    except UnicodeDecodeError:
        return "invalid_utf8"

    try:
        payload = json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except _DuplicateKeyError:
        return "duplicate_json_keys"
    except (json.JSONDecodeError, ValueError):
        return "invalid_json"

    if isinstance(payload, list):
        return "json_array"
    if not isinstance(payload, dict):
        return "json_scalar"
    if not payload:
        return "empty_json_object"

    schema_version = payload.get("schema_version", 1)
    if not _is_int(schema_version) or schema_version not in (1, 2):
        return "invalid_schema_version"
    is_v2 = schema_version == 2

    required_fields = V2_REQUIRED_FIELDS if is_v2 else BASE_REQUIRED_FIELDS
    allowed_fields = V2_ALLOWED_FIELDS if is_v2 else BASE_ALLOWED_FIELDS
    missing = [field for field in required_fields if field not in payload]
    if missing:
        if "event_id" in missing:
            return "missing_event_id"
        if "event_ts" in missing:
            return "missing_event_ts"
        if "producer_id" in missing:
            return "missing_producer_id"
        if "event_type" in missing:
            return "missing_event_type"
        if "product_category" in missing:
            return "missing_product_category"
        return "missing_required_fields"

    if set(payload) - set(allowed_fields):
        return "extra_fields"

    event_id = payload["event_id"]
    if event_id is None:
        return "missing_event_id"
    if not isinstance(event_id, str):
        return "invalid_event_id"
    if event_id == "":
        return "invalid_event_id"
    if len(event_id) > MAX_EVENT_ID_LENGTH:
        return "event_id_too_long"
    if CONTROL_CHARACTERS.search(event_id):
        return "event_id_control_characters"

    producer_id = payload["producer_id"]
    if not isinstance(producer_id, str) or producer_id == "":
        return "invalid_producer_id"

    sequence_number = payload["sequence_number"]
    if not _is_int(sequence_number):
        return "invalid_sequence_number"
    if sequence_number <= 0:
        return "non_positive_sequence_number"

    event_type = payload["event_type"]
    if not isinstance(event_type, str) or event_type == "":
        return "invalid_event_type"
    if event_type not in ALLOWED_EVENT_TYPES:
        return "unknown_event_type"

    customer_id = payload["customer_id"]
    if not _is_int(customer_id):
        return "invalid_customer_id"
    if customer_id <= 0:
        return "non_positive_customer_id"

    product_id = payload["product_id"]
    if not _is_int(product_id):
        return "invalid_product_id"
    if product_id <= 0:
        return "non_positive_product_id"

    product_category = payload["product_category"]
    if not isinstance(product_category, str) or product_category == "":
        return "invalid_product_category"
    if product_category not in ALLOWED_PRODUCT_CATEGORIES:
        return "unknown_product_category"

    quantity = payload["quantity"]
    if isinstance(quantity, float) and not isinstance(quantity, bool):
        return "fractional_quantity"
    if not _is_int(quantity):
        return "invalid_quantity"
    if quantity <= 0:
        return "non_positive_quantity"

    unit_price = payload["unit_price"]
    if not _is_number(unit_price):
        return "invalid_unit_price"
    if not math.isfinite(unit_price):
        return "non_finite_unit_price"
    if unit_price <= 0:
        return "non_positive_unit_price"

    total_amount = payload["total_amount"]
    if not _is_number(total_amount):
        return "invalid_total_amount"
    if not math.isfinite(total_amount):
        return "non_finite_total_amount"
    if total_amount <= 0:
        return "non_positive_total_amount"

    v2_reason = _v2_reason(payload, is_v2)
    if v2_reason is not None:
        return v2_reason

    refund_reason = _refund_reason(payload)
    if refund_reason is not None:
        return refund_reason

    if is_v2:
        expected_total = round(
            quantity * unit_price
            - payload["discount_amount"]
            + payload["tax_amount"]
            + payload["shipping_amount"],
            2,
        )
    else:
        expected_total = round(quantity * unit_price, 2)
    if abs(total_amount - expected_total) > TOTAL_AMOUNT_TOLERANCE:
        return "inconsistent_total_amount"

    event_ts_reason = _event_ts_reason(
        payload["event_ts"], now_epoch, max_future_minutes, max_age_days
    )
    if event_ts_reason is not None:
        return event_ts_reason

    if kafka_key is None:
        return "null_key"
    if kafka_key == "":
        return "empty_key"
    if not isinstance(kafka_key, str) or kafka_key != str(customer_id):
        return "wrong_key"

    return None
