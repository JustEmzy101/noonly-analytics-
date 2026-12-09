"""Spark-native payload parsing and validation.

This is the only validator in the pipeline. It replaces the former Python
``classify_payload`` and the ``remove_udf.py`` prototype so there is no second
set of rules to drift from production behavior.

Three entry points:

* ``parse_payload`` turns a Kafka-shaped DataFrame into the parsed event shape.
* ``add_reject_reason_native`` adds the first applicable ``reject_reason``.
* ``add_duplicate_rejections`` applies the per-batch event_id tie-break.

Validation time is anchored to the Kafka record timestamp, not the batch clock,
so replaying the same record classifies it the same way. ``fallback_now_epoch``
is only used when a record has no usable broker timestamp.
"""
from datetime import datetime, timezone

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from payload_validation import (
    ALLOWED_CHANNELS,
    ALLOWED_CURRENCIES,
    ALLOWED_CUSTOMER_SEGMENTS,
    ALLOWED_DEVICE_TYPES,
    ALLOWED_EVENT_TYPES,
    ALLOWED_PAYMENT_METHODS,
    ALLOWED_PRODUCT_CATEGORIES,
    BASE_ALLOWED_FIELDS,
    BASE_REQUIRED_FIELDS,
    MAX_EVENT_ID_LENGTH,
    TOTAL_AMOUNT_TOLERANCE,
    V2_ALLOWED_FIELDS,
    V2_REQUIRED_FIELDS,
)
from schema_registry import get_event_schema, get_stream_selects
from validation_rules import (
    CONTROL_CHARACTERS,
    DATE_ONLY,
    DIGITS,
    ISO_WITH_TZ,
    NAIVE_ISO,
    SCALAR_JSON,
    blank,
    is_json_integer,
    is_json_null,
    is_json_number,
    is_json_string,
    non_finite,
    trimmed,
)

JSON_OPTIONS = {
    "allowSingleQuotes": "false",
    "allowUnquotedFieldNames": "false",
    "allowComments": "false",
    "allowNumericLeadingZeros": "false",
    "allowNonNumericNumbers": "true",
    "allowBackslashEscapingAnyCharacter": "false",
    "allowUnquotedControlChars": "false",
    "mode": "PERMISSIVE",
}

EVENT_SCHEMA = get_event_schema()

_MISSING_KEY_REASONS = (
    ("event_id", "missing_event_id"),
    ("event_ts", "missing_event_ts"),
    ("producer_id", "missing_producer_id"),
    ("event_type", "missing_event_type"),
    ("product_category", "missing_product_category"),
)

_V2_REQUIRED_STRINGS = (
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
)

_V2_OPTIONAL_STRINGS = (
    "campaign_id",
    "promo_code",
    "original_order_id",
    "return_reason",
    "payment_status",
)


def parse_payload(df: DataFrame) -> DataFrame:
    """Turn Kafka columns into the parsed event shape used by validation.

    Expects the standard Kafka source columns: ``topic``, ``key``, ``value``,
    ``partition``, ``offset``, ``timestamp``.
    """
    return (
        df.select(
            F.col("topic").alias("kafka_topic"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").alias("raw_value"),
            F.col("value").cast("string").alias("raw_payload"),
            F.col("partition").cast("int").alias("kafka_partition"),
            F.col("offset").cast("bigint").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn(
            "payload",
            F.from_json(F.col("raw_payload"), EVENT_SCHEMA, JSON_OPTIONS),
        )
        .select(
            "kafka_topic",
            "kafka_key",
            "raw_value",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "raw_payload",
            "payload",
            *get_stream_selects(exclude={"event_ts"}),
            F.col("payload.event_ts").alias("event_ts_raw"),
            # Accept ISO-8601 (with timezone) first; fall back to epoch millis
            # encoded as a string of digits. Non-numeric strings cast to NULL
            # and remain NULL through the fallback, so genuinely bad values are
            # still rejected downstream.
            F.coalesce(
                F.to_timestamp(F.col("payload.event_ts")),
                (
                    F.col("payload.event_ts").cast("bigint") / F.lit(1000)
                ).cast("timestamp"),
            ).alias("event_ts"),
        )
    )


def add_reject_reason_native(
    df: DataFrame,
    fallback_now_epoch: int,
    max_future_minutes: int = 5,
    max_age_days: int = 30,
) -> DataFrame:
    """Add the first applicable ``reject_reason``, or null for a valid row.

    The input must be the output of ``parse_payload`` (or carry the same
    columns). Validation is replay-stable: the Kafka timestamp is the time
    source, and the batch clock is only a fallback for records without one.
    """
    raw_value = F.col("raw_value")
    raw_payload = F.col("raw_payload")
    kafka_key = F.col("kafka_key")
    kafka_timestamp = F.col("kafka_timestamp")
    payload = F.col("payload")

    event_id = F.col("event_id")
    producer_id = F.col("producer_id")
    sequence_number = F.col("sequence_number")
    event_type = F.col("event_type")
    customer_id = F.col("customer_id")
    product_id = F.col("product_id")
    product_category = F.col("product_category")
    quantity = F.col("quantity")
    unit_price = F.col("unit_price")
    total_amount = F.col("total_amount")
    event_ts = F.col("event_ts")
    event_ts_raw = F.col("event_ts_raw")

    schema_version = F.col("schema_version")
    customer_segment = F.col("customer_segment")
    discount_amount = F.col("discount_amount")
    tax_amount = F.col("tax_amount")
    shipping_amount = F.col("shipping_amount")
    currency = F.col("currency")
    channel = F.col("channel")
    device_type = F.col("device_type")
    payment_method = F.col("payment_method")
    original_order_id = F.col("original_order_id")
    refund_amount = F.col("refund_amount")

    keys = F.json_object_keys(raw_payload)
    trimmed_payload = trimmed(raw_payload)
    starts_object = F.substring(trimmed_payload, 1, 1) == "{"
    starts_array = F.substring(trimmed_payload, 1, 1) == "["
    valid_array = F.from_json(
        raw_payload, T.ArrayType(T.StringType()), JSON_OPTIONS
    ).isNotNull()
    valid_scalar = trimmed_payload.rlike(SCALAR_JSON)
    object_ok = keys.isNotNull() & payload.isNotNull()

    fallback_now = F.lit(
        datetime.fromtimestamp(fallback_now_epoch, tz=timezone.utc)
    )
    validation_now = F.when(
        kafka_timestamp.isNotNull()
        & (
            kafka_timestamp
            >= F.lit(datetime(1970, 1, 1, tzinfo=timezone.utc))
        ),
        kafka_timestamp,
    ).otherwise(fallback_now)

    future_limit = validation_now + F.expr(
        f"INTERVAL {int(max_future_minutes)} MINUTES"
    )
    age_limit = validation_now - F.expr(f"INTERVAL {int(max_age_days)} DAYS")

    is_v2 = schema_version == F.lit(2)
    base_required = F.array(
        *[F.lit(field) for field in BASE_REQUIRED_FIELDS]
    )
    base_allowed = F.array(*[F.lit(field) for field in BASE_ALLOWED_FIELDS])
    v2_required = F.array(*[F.lit(field) for field in V2_REQUIRED_FIELDS])
    v2_allowed = F.array(*[F.lit(field) for field in V2_ALLOWED_FIELDS])
    required_keys = F.when(is_v2, v2_required).otherwise(base_required)
    allowed_keys = F.when(is_v2, v2_allowed).otherwise(base_allowed)
    missing_keys = F.array_except(required_keys, keys)
    extra_keys = F.array_except(keys, allowed_keys)

    checks: list[tuple[F.Column, str]] = []

    def add(condition: F.Column, reason: str) -> None:
        checks.append((condition, reason))

    # ------------------------------------------------------------------ #
    # Encoding / JSON shape
    # ------------------------------------------------------------------ #
    add(raw_value.isNull(), "null_payload")
    add(F.length(raw_value) == 0, "empty_payload")
    add(F.hex(F.substring(raw_value, 1, 3)).rlike("(?i)^EFBBBF"), "utf8_bom")
    add(
        raw_value.isNotNull()
        & (F.encode(F.decode(raw_value, "UTF-8"), "UTF-8") != raw_value),
        "invalid_utf8",
    )
    add(
        ~object_ok & (starts_object | (starts_array & ~valid_array)),
        "invalid_json",
    )
    add(
        object_ok & (F.size(keys) != F.size(F.array_distinct(keys))),
        "duplicate_json_keys",
    )
    add(~object_ok & valid_array, "json_array")
    add(
        ~object_ok & ~starts_object & ~starts_array & valid_scalar,
        "json_scalar",
    )
    add(
        ~object_ok & ~starts_object & ~starts_array & ~valid_scalar,
        "invalid_json",
    )
    add(object_ok & (F.size(keys) == 0), "empty_json_object")

    # A record without a broker timestamp cannot be assigned to a day
    # partition in bronze, so it belongs in the rejected table.
    add(kafka_timestamp.isNull(), "missing_kafka_timestamp")

    # ------------------------------------------------------------------ #
    # Schema version
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & F.array_contains(keys, "schema_version")
        & schema_version.isNull(),
        "invalid_schema_version",
    )
    add(
        object_ok
        & schema_version.isNotNull()
        & ~is_json_integer(raw_payload, "schema_version"),
        "invalid_schema_version",
    )
    add(
        schema_version.isNotNull() & ~schema_version.isin(1, 2),
        "invalid_schema_version",
    )

    # ------------------------------------------------------------------ #
    # Missing / extra fields
    # ------------------------------------------------------------------ #
    for field, reason in _MISSING_KEY_REASONS:
        add(object_ok & F.array_contains(missing_keys, field), reason)
    add(object_ok & (F.size(missing_keys) > 0), "missing_required_fields")
    add(object_ok & (F.size(extra_keys) > 0), "extra_fields")

    # ------------------------------------------------------------------ #
    # event_id
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & event_id.isNotNull()
        & ~is_json_string(raw_payload, "event_id"),
        "invalid_event_id",
    )
    add(
        object_ok
        & F.array_contains(keys, "event_id")
        & ~is_json_null(raw_payload, "event_id")
        & ~is_json_string(raw_payload, "event_id"),
        "invalid_event_id",
    )
    add(event_id.isNull(), "missing_event_id")
    add(event_id == "", "invalid_event_id")
    add(F.length(event_id) > MAX_EVENT_ID_LENGTH, "event_id_too_long")
    add(event_id.rlike(CONTROL_CHARACTERS), "event_id_control_characters")

    # ------------------------------------------------------------------ #
    # producer_id
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & producer_id.isNotNull()
        & ~is_json_string(raw_payload, "producer_id"),
        "invalid_producer_id",
    )
    add(
        producer_id.isNull() | (F.length(producer_id) == 0),
        "invalid_producer_id",
    )

    # ------------------------------------------------------------------ #
    # sequence_number
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & sequence_number.isNotNull()
        & ~is_json_integer(raw_payload, "sequence_number"),
        "invalid_sequence_number",
    )
    add(sequence_number.isNull(), "invalid_sequence_number")
    add(sequence_number <= 0, "non_positive_sequence_number")

    # ------------------------------------------------------------------ #
    # event_type
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & event_type.isNotNull()
        & ~is_json_string(raw_payload, "event_type"),
        "invalid_event_type",
    )
    add(
        event_type.isNull() | (F.length(event_type) == 0),
        "invalid_event_type",
    )
    add(
        event_type.isNotNull() & ~event_type.isin(*ALLOWED_EVENT_TYPES),
        "unknown_event_type",
    )

    # ------------------------------------------------------------------ #
    # customer_id / product_id
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & customer_id.isNotNull()
        & ~is_json_integer(raw_payload, "customer_id"),
        "invalid_customer_id",
    )
    add(customer_id.isNull(), "invalid_customer_id")
    add(customer_id <= 0, "non_positive_customer_id")
    add(
        object_ok
        & product_id.isNotNull()
        & ~is_json_integer(raw_payload, "product_id"),
        "invalid_product_id",
    )
    add(product_id.isNull(), "invalid_product_id")
    add(product_id <= 0, "non_positive_product_id")

    # ------------------------------------------------------------------ #
    # product_category
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & product_category.isNotNull()
        & ~is_json_string(raw_payload, "product_category"),
        "invalid_product_category",
    )
    add(
        product_category.isNull() | (F.length(product_category) == 0),
        "invalid_product_category",
    )
    add(
        product_category.isNotNull()
        & ~product_category.isin(*ALLOWED_PRODUCT_CATEGORIES),
        "unknown_product_category",
    )

    # ------------------------------------------------------------------ #
    # quantity
    # ------------------------------------------------------------------ #
    quantity_is_number = is_json_number(raw_payload, "quantity")
    quantity_is_integer = is_json_integer(raw_payload, "quantity")
    add(quantity.isNotNull() & ~quantity_is_number, "invalid_quantity")
    # Check the raw token, not the parsed IntegerType value: Spark may truncate
    # a fractional number before validation sees it.
    add(quantity_is_number & ~quantity_is_integer, "fractional_quantity")
    add(quantity.isNull(), "invalid_quantity")
    add(quantity <= 0, "non_positive_quantity")

    # ------------------------------------------------------------------ #
    # unit_price / total_amount
    # ------------------------------------------------------------------ #
    add(
        unit_price.isNotNull()
        & ~is_json_number(raw_payload, "unit_price"),
        "invalid_unit_price",
    )
    add(unit_price.isNull(), "invalid_unit_price")
    add(non_finite(unit_price), "non_finite_unit_price")
    add(unit_price <= 0, "non_positive_unit_price")

    add(
        total_amount.isNotNull()
        & ~is_json_number(raw_payload, "total_amount"),
        "invalid_total_amount",
    )
    add(total_amount.isNull(), "invalid_total_amount")
    add(non_finite(total_amount), "non_finite_total_amount")
    add(total_amount <= 0, "non_positive_total_amount")

    # ------------------------------------------------------------------ #
    # v2 required strings
    # ------------------------------------------------------------------ #
    for field in _V2_REQUIRED_STRINGS:
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~is_json_string(raw_payload, field),
            f"invalid_{field}",
        )
        add(
            is_v2 & blank(column),
            f"invalid_{field}",
        )

    # ------------------------------------------------------------------ #
    # v2 enums
    # ------------------------------------------------------------------ #
    add(
        is_v2
        & customer_segment.isNotNull()
        & ~customer_segment.isin(*ALLOWED_CUSTOMER_SEGMENTS),
        "unknown_customer_segment",
    )
    add(
        is_v2 & currency.isNotNull() & ~currency.isin(*ALLOWED_CURRENCIES),
        "unknown_currency",
    )
    add(
        is_v2 & channel.isNotNull() & ~channel.isin(*ALLOWED_CHANNELS),
        "unknown_channel",
    )
    add(
        is_v2
        & device_type.isNotNull()
        & ~device_type.isin(*ALLOWED_DEVICE_TYPES),
        "unknown_device_type",
    )
    add(
        is_v2
        & payment_method.isNotNull()
        & ~payment_method.isin(*ALLOWED_PAYMENT_METHODS),
        "unknown_payment_method",
    )

    # ------------------------------------------------------------------ #
    # v2 money fields
    # ------------------------------------------------------------------ #
    for field in ("discount_amount", "tax_amount", "shipping_amount"):
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~is_json_number(raw_payload, field),
            f"invalid_{field}",
        )
        add(is_v2 & column.isNull(), f"invalid_{field}")
        add(is_v2 & non_finite(column), f"non_finite_{field}")
        add(is_v2 & (column < 0), f"negative_{field}")

    # ------------------------------------------------------------------ #
    # v2 optional strings
    # ------------------------------------------------------------------ #
    for field in _V2_OPTIONAL_STRINGS:
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~is_json_string(raw_payload, field),
            f"invalid_{field}",
        )

    # ------------------------------------------------------------------ #
    # Refunds (valid on v1 and v2)
    # ------------------------------------------------------------------ #
    is_refund = event_type == F.lit("refund")
    add(
        is_refund
        & original_order_id.isNotNull()
        & ~is_json_string(raw_payload, "original_order_id"),
        "invalid_original_order_id",
    )
    add(
        is_refund & blank(original_order_id),
        "invalid_original_order_id",
    )
    add(
        is_refund
        & refund_amount.isNotNull()
        & ~is_json_number(raw_payload, "refund_amount"),
        "invalid_refund_amount",
    )
    add(is_refund & refund_amount.isNull(), "invalid_refund_amount")
    add(is_refund & non_finite(refund_amount), "non_finite_refund_amount")
    add(is_refund & (refund_amount <= 0), "non_positive_refund_amount")
    add(
        is_refund
        & refund_amount.isNotNull()
        & total_amount.isNotNull()
        & (
            F.abs(refund_amount - total_amount)
            > F.lit(TOTAL_AMOUNT_TOLERANCE)
        ),
        "inconsistent_refund_amount",
    )

    # ------------------------------------------------------------------ #
    # total_amount consistency
    # ------------------------------------------------------------------ #
    v1_expected_total = F.round(quantity * unit_price, 2)
    v2_expected_total = F.round(
        quantity * unit_price
        - discount_amount
        + tax_amount
        + shipping_amount,
        2,
    )
    expected_total = F.when(is_v2, v2_expected_total).otherwise(
        v1_expected_total
    )
    add(
        quantity.isNotNull()
        & unit_price.isNotNull()
        & total_amount.isNotNull()
        & (
            F.abs(total_amount - expected_total)
            > F.lit(TOTAL_AMOUNT_TOLERANCE)
        ),
        "inconsistent_total_amount",
    )

    # ------------------------------------------------------------------ #
    # event_ts
    # ------------------------------------------------------------------ #
    add(
        object_ok
        & F.array_contains(keys, "event_ts")
        & ~is_json_null(raw_payload, "event_ts")
        & ~is_json_string(raw_payload, "event_ts"),
        "wrong_type_event_ts",
    )
    add(event_ts_raw.isNull(), "missing_event_ts")
    add(event_ts_raw == "", "empty_event_ts")
    add(event_ts_raw.rlike(DATE_ONLY), "event_ts_date_only")
    add(event_ts_raw.rlike(NAIVE_ISO), "event_ts_missing_timezone")
    # event_ts is accepted as ISO-8601-with-timezone OR epoch millis (all digits).
    add(
        event_ts_raw.isNotNull()
        & ~event_ts_raw.rlike(ISO_WITH_TZ)
        & ~event_ts_raw.rlike(DIGITS),
        "unparseable_event_ts",
    )
    add(
        (event_ts_raw.rlike(ISO_WITH_TZ) | event_ts_raw.rlike(DIGITS))
        & event_ts.isNull(),
        "event_ts_invalid_calendar",
    )
    add(event_ts > future_limit, "event_ts_in_future")
    add(event_ts < age_limit, "event_ts_too_old")

    # ------------------------------------------------------------------ #
    # Kafka key
    # ------------------------------------------------------------------ #
    add(kafka_key.isNull(), "null_key")
    add(kafka_key == "", "empty_key")
    add(
        kafka_key.isNotNull()
        & (kafka_key != customer_id.cast("string")),
        "wrong_key",
    )

    reason = F.coalesce(
        *[F.when(condition, F.lit(reason)) for condition, reason in checks]
    )
    return df.withColumn("reject_reason", reason)


def add_duplicate_rejections(df: DataFrame) -> DataFrame:
    """Mark intra-batch duplicate event_ids as rejected.

    Valid rows beat rejected rows, then the newest event wins. The Kafka
    coordinates are the final deterministic tie-breaker. Cross-batch duplicates
    are resolved by the silver MERGE on ``event_id``.
    """
    duplicate_window = Window.partitionBy("event_id").orderBy(
        F.col("reject_reason").isNull().desc(),
        F.col("event_ts").desc_nulls_last(),
        F.col("kafka_timestamp").desc_nulls_last(),
        F.col("kafka_topic").desc_nulls_last(),
        F.col("kafka_partition").desc_nulls_last(),
        F.col("kafka_offset").desc_nulls_last(),
    )
    return (
        df.withColumn(
            "_duplicate_rn", F.row_number().over(duplicate_window)
        )
        .withColumn(
            "reject_reason",
            F.when(
                F.col("reject_reason").isNull()
                & (F.col("_duplicate_rn") > 1),
                "duplicate_event_id",
            ).otherwise(F.col("reject_reason")),
        )
        .drop("_duplicate_rn")
    )
