import json
import logging
import os
import random
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from kafka import KafkaAdminClient, KafkaProducer
from kafka.admin import NewTopic
from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("python-producer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "events")
PRODUCE_INTERVAL_SECONDS = float(os.getenv("PRODUCE_INTERVAL_SECONDS", "1"))
PRODUCE_LIMIT = int(os.getenv("PRODUCE_LIMIT", "0"))
TOPIC_PARTITIONS = int(os.getenv("KAFKA_TOPIC_PARTITIONS", "1"))
TOPIC_REPLICATION_FACTOR = int(os.getenv("KAFKA_TOPIC_REPLICATION_FACTOR", "1"))
PRODUCER_ID = os.getenv("PRODUCER_ID", "python-producer")

REFERENCE_PATH = os.getenv("REFERENCE_PATH", "")
_REFERENCE_CANDIDATES = [
    REFERENCE_PATH,
    "/opt/reference",
    str(Path(__file__).resolve().parent.parent / "reference"),
]
for _candidate in _REFERENCE_CANDIDATES:
    if _candidate and (Path(_candidate) / "retail_reference.py").exists():
        sys.path.insert(0, _candidate)
        break
else:
    raise RuntimeError(
        "retail_reference.py not found; set REFERENCE_PATH to the reference directory"
    )

from retail_reference import (  # noqa: E402
    CAMPAIGNS,
    CHANNELS,
    CUSTOMERS,
    PAYMENT_METHODS,
    PRODUCTS,
    RETURN_REASONS,
)

ALL_INVALID_PATTERNS = [
    "invalid_json",
    "empty_payload",
    "null_payload",
    "empty_json_object",
    "json_array",
    "json_scalar",
    "duplicate_json_keys",
    "utf8_bom",
    "invalid_utf8",
    "missing_event_id",
    "null_event_id",
    "empty_event_id",
    "wrong_type_event_id",
    "wrong_field_name_event_id",
    "missing_event_ts",
    "null_event_ts",
    "wrong_type_event_ts",
    "unparseable_event_ts",
    "empty_event_ts",
    "date_only_event_ts",
    "timezone_missing_event_ts",
    "epoch_millis_event_ts",
    "invalid_calendar_event_ts",
    "future_event_ts",
    "ancient_event_ts",
    "missing_required_fields",
    "missing_producer_id",
    "wrong_type_sequence_number",
    "negative_sequence_number",
    "zero_sequence_number",
    "out_of_order_sequence_number",
    "wrong_type_customer_id",
    "negative_customer_id",
    "zero_customer_id",
    "wrong_type_product_id",
    "negative_product_id",
    "zero_product_id",
    "wrong_type_quantity",
    "negative_quantity",
    "zero_quantity",
    "fractional_quantity",
    "wrong_type_unit_price",
    "negative_unit_price",
    "zero_unit_price",
    "non_finite_unit_price",
    "wrong_type_total_amount",
    "negative_total_amount",
    "zero_total_amount",
    "non_finite_total_amount",
    "inconsistent_total_amount",
    "missing_event_type",
    "unknown_event_type",
    "empty_event_type",
    "wrong_type_event_type",
    "missing_product_category",
    "unknown_product_category",
    "empty_product_category",
    "wrong_type_product_category",
    "extra_fields",
    "oversized_event_id",
    "control_characters",
    "non_numeric_numeric_fields",
    "duplicate_event_id",
    "null_key",
    "empty_key",
    "wrong_key",
    "missing_session_id",
    "missing_order_id",
    "invalid_schema_version",
    "negative_discount_amount",
    "unknown_channel",
    "unknown_payment_method",
]


def env_rate(name: str, default: float) -> float:
    try:
        value = float(os.getenv(name, str(default)))
    except ValueError:
        logger.warning("Invalid %s; using %s", name, default)
        return default
    return min(max(value, 0.0), 1.0)


def load_invalid_patterns() -> list[str]:
    raw = os.getenv("INVALID_EVENT_PATTERNS", "all").strip()
    if not raw or raw.lower() == "all":
        return list(ALL_INVALID_PATTERNS)
    if raw.lower() in {"none", "off", "disabled"}:
        return []

    selected = [name.strip() for name in raw.split(",") if name.strip()]
    unknown = [name for name in selected if name not in ALL_INVALID_PATTERNS]
    if unknown:
        logger.warning("Ignoring unknown invalid event patterns: %s", ", ".join(unknown))

    valid = [name for name in selected if name in ALL_INVALID_PATTERNS]
    if not valid:
        logger.warning("No valid invalid event patterns configured; using all")
        return list(ALL_INVALID_PATTERNS)
    return valid


INVALID_EVENT_RATE = env_rate("INVALID_EVENT_RATE", 0.1)
INVALID_EVENT_PATTERNS = load_invalid_patterns()

RANDOM_SEED = os.getenv("PRODUCER_RANDOM_SEED", "").strip()
if RANDOM_SEED:
    try:
        random.seed(int(RANDOM_SEED))
    except ValueError:
        logger.warning("Invalid PRODUCER_RANDOM_SEED; using system randomness")


@dataclass(frozen=True)
class RawPayload:
    data: bytes


def serialize_key(value: Any) -> bytes | None:
    if value is None:
        return None
    return str(value).encode("utf-8")


def serialize_value(value: Any) -> bytes | None:
    if value is None:
        return None
    if isinstance(value, RawPayload):
        return value.data
    return json.dumps(value).encode("utf-8")


def payload_preview(value: Any) -> str:
    if isinstance(value, RawPayload):
        return value.data.decode("utf-8", errors="backslashreplace")
    return json.dumps(value, ensure_ascii=False)


def wait_for_kafka(max_attempts: int = 60, delay_seconds: int = 5) -> KafkaAdminClient:
    for attempt in range(1, max_attempts + 1):
        try:
            logger.info("Connecting to Kafka at %s (attempt %s/%s)", BOOTSTRAP_SERVERS, attempt, max_attempts)
            return KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS)
        except NoBrokersAvailable:
            logger.warning("Kafka is not ready yet, retrying in %s seconds", delay_seconds)
            time.sleep(delay_seconds)
    raise RuntimeError(f"Kafka at {BOOTSTRAP_SERVERS} did not become ready in time")


def ensure_topic(admin_client: KafkaAdminClient) -> None:
    topic = NewTopic(
        name=TOPIC,
        num_partitions=TOPIC_PARTITIONS,
        replication_factor=TOPIC_REPLICATION_FACTOR,
    )
    try:
        admin_client.create_topics([topic], validate_only=False)
        logger.info("Created topic '%s'", TOPIC)
    except TopicAlreadyExistsError:
        logger.info("Topic '%s' already exists", TOPIC)


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=serialize_key,
        value_serializer=serialize_value,
        acks="all",
        linger_ms=50,
        retries=10,
    )


class SessionBuilder:
    """Generate coherent v2 event sequences for a single shopping session."""

    def __init__(self) -> None:
        self.session: dict[str, Any] | None = None

    def _new_session(self) -> None:
        customer = random.choice(CUSTOMERS)
        product = random.choice(PRODUCTS)
        quantity = random.randint(1, 5)
        unit_price = round(product["list_price"] * random.uniform(0.9, 1.1), 2)
        subtotal = round(quantity * unit_price, 2)
        discount = 0.0
        if random.random() < 0.25:
            discount = round(subtotal * random.choice((0.05, 0.10, 0.15)), 2)
        tax = round((subtotal - discount) * 0.08, 2)
        shipping = 0.0 if subtotal >= 100 else 5.99
        total = round(subtotal - discount + tax + shipping, 2)
        channel = random.choice(CHANNELS)
        campaign = random.choice(CAMPAIGNS) if random.random() < 0.30 else None

        roll = random.random()
        if roll < 0.60:
            steps = ["view", "add_to_cart", "checkout", "purchase"]
            if random.random() < 0.15:
                steps.append("refund")
        elif roll < 0.75:
            steps = ["view"]
        elif roll < 0.88:
            steps = ["view", "add_to_cart"]
        else:
            steps = ["view", "add_to_cart", "checkout"]

        self.session = {
            "customer": customer,
            "product": product,
            "quantity": quantity,
            "unit_price": unit_price,
            "discount": discount,
            "tax": tax,
            "shipping": shipping,
            "total": total,
            "channel": channel,
            "campaign": campaign,
            "payment_method": random.choice(PAYMENT_METHODS)["payment_method"],
            "session_id": f"sess-{uuid.uuid4()}",
            "order_id": f"ord-{uuid.uuid4()}",
            "steps": steps,
            "step": 0,
        }

    def next_event(self, sequence_number: int) -> dict:
        if self.session is None or self.session["step"] >= len(self.session["steps"]):
            self._new_session()

        session = self.session
        event_type = session["steps"][session["step"]]
        session["step"] += 1
        customer = session["customer"]
        product = session["product"]
        campaign = session["campaign"]
        is_refund = event_type == "refund"

        if is_refund:
            discount = session["discount"]
            tax = session["tax"]
            shipping = session["shipping"]
            total = session["total"]
            refund_amount = total
            original_order_id = session["order_id"]
            return_reason = random.choice(RETURN_REASONS)
            payment_status = "refunded"
        else:
            discount = session["discount"]
            tax = session["tax"]
            shipping = session["shipping"]
            total = session["total"]
            refund_amount = 0.0
            original_order_id = ""
            return_reason = ""
            payment_status = "captured" if event_type == "purchase" else "pending"

        return {
            "schema_version": 2,
            "event_id": str(uuid.uuid4()),
            "producer_id": PRODUCER_ID,
            "sequence_number": sequence_number,
            "event_type": event_type,
            "event_ts": datetime.now(timezone.utc).isoformat(),
            "session_id": session["session_id"],
            "order_id": session["order_id"],
            "customer_id": customer["customer_id"],
            "customer_segment": customer["customer_segment"],
            "country": customer["country"],
            "region": customer["region"],
            "product_id": product["product_id"],
            "product_category": product["product_category"],
            "product_brand": product["product_brand"],
            "quantity": session["quantity"],
            "unit_price": session["unit_price"],
            "discount_amount": discount,
            "tax_amount": tax,
            "shipping_amount": shipping,
            "total_amount": total,
            "currency": customer["currency"],
            "channel": session["channel"]["channel"],
            "device_type": session["channel"]["device_type"],
            "campaign_id": campaign["campaign_id"] if campaign else "",
            "promo_code": campaign["promo_code"] if campaign else "",
            "payment_method": session["payment_method"],
            "payment_status": payment_status,
            "original_order_id": original_order_id,
            "refund_amount": refund_amount,
            "return_reason": return_reason,
        }


def corrupt_event(
    event: dict,
    pattern: str,
    last_event_id: str | None,
) -> tuple[Any, str | None]:
    payload: Any = dict(event)
    key: str | None = str(event["customer_id"])

    if pattern == "invalid_json":
        payload = RawPayload(b'{"event_id": "broken", "event_ts": ')
    elif pattern == "empty_payload":
        payload = RawPayload(b"")
    elif pattern == "null_payload":
        payload = None
    elif pattern == "empty_json_object":
        payload = RawPayload(b"{}")
    elif pattern == "json_array":
        payload = RawPayload(b"[]")
    elif pattern == "json_scalar":
        payload = RawPayload(b'"not-an-object"')
    elif pattern == "duplicate_json_keys":
        payload = RawPayload(
            b'{"event_id": "first", "event_id": "second", '
            b'"event_ts": "2026-10-24T12:00:00+00:00"}'
        )
    elif pattern == "utf8_bom":
        payload = RawPayload(
            b'\xef\xbb\xbf{"event_id": "bom", '
            b'"event_ts": "2026-10-24T12:00:00+00:00"}'
        )
    elif pattern == "invalid_utf8":
        payload = RawPayload(
            b'{"event_id": "\xff", "event_ts": "2026-10-24T12:00:00+00:00"}'
        )
    elif pattern == "missing_event_id":
        payload.pop("event_id", None)
    elif pattern == "null_event_id":
        payload["event_id"] = None
    elif pattern == "empty_event_id":
        payload["event_id"] = ""
    elif pattern == "wrong_type_event_id":
        payload["event_id"] = {"bad": "type"}
    elif pattern == "wrong_field_name_event_id":
        payload["Event_ID"] = payload.pop("event_id")
    elif pattern == "missing_event_ts":
        payload.pop("event_ts", None)
    elif pattern == "null_event_ts":
        payload["event_ts"] = None
    elif pattern == "wrong_type_event_ts":
        payload["event_ts"] = {"bad": "type"}
    elif pattern == "unparseable_event_ts":
        payload["event_ts"] = "not-a-timestamp"
    elif pattern == "empty_event_ts":
        payload["event_ts"] = ""
    elif pattern == "date_only_event_ts":
        payload["event_ts"] = datetime.now(timezone.utc).date().isoformat()
    elif pattern == "timezone_missing_event_ts":
        payload["event_ts"] = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
    elif pattern == "epoch_millis_event_ts":
        payload["event_ts"] = str(int(datetime.now(timezone.utc).timestamp() * 1000))
    elif pattern == "invalid_calendar_event_ts":
        payload["event_ts"] = "2026-02-30T12:00:00+00:00"
    elif pattern == "future_event_ts":
        payload["event_ts"] = (
            datetime.now(timezone.utc) + timedelta(days=3650)
        ).isoformat()
    elif pattern == "ancient_event_ts":
        payload["event_ts"] = "1970-01-01T00:00:00+00:00"
    elif pattern == "missing_required_fields":
        payload.pop("event_id", None)
        payload.pop("event_ts", None)
    elif pattern == "missing_producer_id":
        payload.pop("producer_id", None)
    elif pattern == "wrong_type_sequence_number":
        payload["sequence_number"] = {"bad": "type"}
    elif pattern == "negative_sequence_number":
        payload["sequence_number"] = -1
    elif pattern == "zero_sequence_number":
        payload["sequence_number"] = 0
    elif pattern == "out_of_order_sequence_number":
        payload["sequence_number"] = int(event["sequence_number"]) - 100
    elif pattern == "wrong_type_customer_id":
        payload["customer_id"] = {"bad": "type"}
    elif pattern == "negative_customer_id":
        payload["customer_id"] = -1
    elif pattern == "zero_customer_id":
        payload["customer_id"] = 0
    elif pattern == "wrong_type_product_id":
        payload["product_id"] = {"bad": "type"}
    elif pattern == "negative_product_id":
        payload["product_id"] = -1
    elif pattern == "zero_product_id":
        payload["product_id"] = 0
    elif pattern == "wrong_type_quantity":
        payload["quantity"] = {"bad": "type"}
    elif pattern == "negative_quantity":
        payload["quantity"] = -1
    elif pattern == "zero_quantity":
        payload["quantity"] = 0
    elif pattern == "fractional_quantity":
        payload["quantity"] = 1.5
    elif pattern == "wrong_type_unit_price":
        payload["unit_price"] = {"bad": "type"}
    elif pattern == "negative_unit_price":
        payload["unit_price"] = -1.0
    elif pattern == "zero_unit_price":
        payload["unit_price"] = 0.0
    elif pattern == "non_finite_unit_price":
        payload["unit_price"] = float("nan")
    elif pattern == "wrong_type_total_amount":
        payload["total_amount"] = {"bad": "type"}
    elif pattern == "negative_total_amount":
        payload["total_amount"] = -1.0
    elif pattern == "zero_total_amount":
        payload["total_amount"] = 0.0
    elif pattern == "non_finite_total_amount":
        payload["total_amount"] = float("inf")
    elif pattern == "inconsistent_total_amount":
        payload["total_amount"] = round(float(event["total_amount"]) + 10.0, 2)
    elif pattern == "missing_event_type":
        payload.pop("event_type", None)
    elif pattern == "unknown_event_type":
        payload["event_type"] = "unknown_event"
    elif pattern == "empty_event_type":
        payload["event_type"] = ""
    elif pattern == "wrong_type_event_type":
        payload["event_type"] = {"bad": "type"}
    elif pattern == "missing_product_category":
        payload.pop("product_category", None)
    elif pattern == "unknown_product_category":
        payload["product_category"] = "toys"
    elif pattern == "empty_product_category":
        payload["product_category"] = ""
    elif pattern == "wrong_type_product_category":
        payload["product_category"] = {"bad": "type"}
    elif pattern == "extra_fields":
        payload["unexpected_field"] = {"nested": [1, 2, 3]}
    elif pattern == "oversized_event_id":
        payload["event_id"] = "x" * 1024
    elif pattern == "control_characters":
        payload["event_id"] = f"evt-\u0000-\n-{uuid.uuid4()}"
    elif pattern == "non_numeric_numeric_fields":
        for field in (
            "sequence_number",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
        ):
            payload[field] = "not-a-number"
    elif pattern == "duplicate_event_id":
        if last_event_id is not None:
            payload["event_id"] = last_event_id
    elif pattern == "missing_session_id":
        payload.pop("session_id", None)
    elif pattern == "missing_order_id":
        payload.pop("order_id", None)
    elif pattern == "invalid_schema_version":
        payload["schema_version"] = 99
    elif pattern == "negative_discount_amount":
        payload["discount_amount"] = -1.0
    elif pattern == "unknown_channel":
        payload["channel"] = "carrier_pigeon"
    elif pattern == "unknown_payment_method":
        payload["payment_method"] = "cash"
    elif pattern == "null_key":
        key = None
    elif pattern == "empty_key":
        key = ""
    elif pattern == "wrong_key":
        key = str(event["customer_id"] + 1)

    return payload, key


def main() -> None:
    admin_client = wait_for_kafka()
    try:
        ensure_topic(admin_client)
    finally:
        admin_client.close()

    producer = build_producer()
    session_builder = SessionBuilder()
    sent = 0
    last_event_id: str | None = None

    logger.info(
        "Invalid event rate=%s patterns=%s seed=%s",
        INVALID_EVENT_RATE,
        ",".join(INVALID_EVENT_PATTERNS),
        RANDOM_SEED or "random",
    )

    try:
        while PRODUCE_LIMIT == 0 or sent < PRODUCE_LIMIT:
            event = session_builder.next_event(sent + 1)
            payload: Any = event
            event_key: str | None = str(event["customer_id"])
            pattern = "valid"

            if INVALID_EVENT_PATTERNS and random.random() < INVALID_EVENT_RATE:
                pattern = random.choice(INVALID_EVENT_PATTERNS)
                payload, event_key = corrupt_event(event, pattern, last_event_id)

            metadata = producer.send(TOPIC, key=event_key, value=payload).get(timeout=10)
            sent += 1

            if isinstance(payload, dict) and isinstance(payload.get("event_id"), str):
                last_event_id = payload["event_id"]

            logger.info(
                "Produced event %s to topic=%s partition=%s offset=%s pattern=%s key=%r payload=%s",
                sent,
                metadata.topic,
                metadata.partition,
                metadata.offset,
                pattern,
                event_key,
                payload_preview(payload),
            )
            time.sleep(PRODUCE_INTERVAL_SECONDS)
    except KeyboardInterrupt:
        logger.info("Stopping producer after %s events", sent)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
