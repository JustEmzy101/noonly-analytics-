import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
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
from kafka import KafkaAdminClient
from kafka.errors import KafkaError, NoBrokersAvailable

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("spark-kafka-to-iceberg")

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _env_identifier(name: str, default: str) -> str:
    value = os.getenv(name, default).strip()
    if not _IDENTIFIER.fullmatch(value):
        raise ValueError(
            f"{name} must be a single SQL identifier matching "
            f"{_IDENTIFIER.pattern!r}; got {value!r}"
        )
    return value


APP_NAME = os.getenv("SPARK_APP_NAME", "spark-kafka-to-iceberg")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "latest")
KAFKA_FAIL_ON_DATA_LOSS = os.getenv(
    "KAFKA_FAIL_ON_DATA_LOSS", "false"
).strip().lower() in {"1", "true", "yes", "on"}
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")
ICEBERG_CATALOG = _env_identifier("ICEBERG_CATALOG", "nessie")
ICEBERG_NAMESPACE = _env_identifier("ICEBERG_NAMESPACE", "streaming")
ICEBERG_TABLE = _env_identifier("ICEBERG_TABLE", "events")
ICEBERG_RAW_TABLE = _env_identifier("ICEBERG_RAW_TABLE", "events_raw")
NESSIE_REF = os.getenv("NESSIE_REF", "main")
S3_BUCKET = os.getenv("S3_BUCKET", "warehouse")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION",
    f"s3a://{S3_BUCKET}/_checkpoints/streaming/events",
)
OUTPUT_SHUFFLE_PARTITIONS = os.getenv("OUTPUT_SHUFFLE_PARTITIONS", "2")
WAIT_FOR_KAFKA_ATTEMPTS = int(os.getenv("WAIT_FOR_KAFKA_ATTEMPTS", "60"))
WAIT_FOR_KAFKA_DELAY_SECONDS = int(os.getenv("WAIT_FOR_KAFKA_DELAY_SECONDS", "5"))

EVENT_TS_MAX_FUTURE_MINUTES = int(os.getenv("EVENT_TS_MAX_FUTURE_MINUTES", "5"))
EVENT_TS_MAX_AGE_DAYS = int(os.getenv("EVENT_TS_MAX_AGE_DAYS", "30"))
SILVER_MERGE_LOOKBACK_DAYS = float(
    os.getenv("SILVER_MERGE_LOOKBACK_DAYS", "1")
)
SILVER_MERGE_FUTURE_TOLERANCE_MINUTES = int(
    os.getenv(
        "SILVER_MERGE_FUTURE_TOLERANCE_MINUTES",
        str(EVENT_TS_MAX_FUTURE_MINUTES),
    )
)

FULL_TABLE_NAME = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_TABLE}"
FULL_RAW_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_RAW_TABLE}"
REJECTED_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.events_rejected"

JSON_OPTIONS = {
    "allowSingleQuotes": "false",
    "allowUnquotedFieldNames": "false",
    "allowComments": "false",
    "allowNonNumericNumbers": "true",
    "allowBackslashEscapingAnyCharacter": "false",
    "allowUnquotedControlChars": "false",
    "mode": "PERMISSIVE",
}

CONTROL_CHARACTERS = r"[\x00-\x1F\x7F]"
DATE_ONLY = r"^\d{4}-\d{2}-\d{2}$"
DIGITS = r"^\d+$"
NAIVE_ISO = r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:[.,]\d+)?$"
ISO_WITH_TZ = (
    r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}"
    r"(?:[.,]\d+)?(?:[Zz]|[+-]\d{2}(?::?\d{2})?)$"
)
JSON_STRING = r'"(?:[^"\\\x00-\x1F]|\\["\\/bfnrt]|\\u[0-9a-fA-F]{4})*"'
SCALAR_JSON = (
    r"^(?:"
    + JSON_STRING
    + r"|true|false|null|NaN|Infinity|-Infinity"
    r"|-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?)$"
)
JSON_NUMBER = r"-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?"
JSON_VALUE_TOKEN = (
    r"(?:"
    + JSON_STRING
    + r"|true|false|null|NaN|Infinity|-Infinity|"
    + JSON_NUMBER
    + r"|\{|\[)"
)
JSON_NUMBER_TOKEN = rf"^(?:{JSON_NUMBER}|NaN|Infinity|-Infinity)$"
JSON_INTEGER_TOKEN = r"^-?(?:0|[1-9]\d*)$"
DOUBLE_MAX = 1.7976931348623157e308

TARGET_COLUMNS = [
    "event_id", "producer_id", "sequence_number", "event_type", "customer_id",
    "product_id", "product_category", "quantity", "unit_price", "total_amount",
    "event_ts", "kafka_key", "kafka_topic", "kafka_partition", "kafka_offset",
    "kafka_timestamp", "ingest_ts", "raw_payload", "schema_version", "session_id",
    "order_id", "customer_segment", "country", "region", "product_brand",
    "discount_amount", "tax_amount", "shipping_amount", "currency", "channel",
    "device_type", "campaign_id", "promo_code", "payment_method",
    "payment_status", "original_order_id", "refund_amount", "return_reason",
]

V2_COLUMN_DDL = [
    ("schema_version", "INT"),
    ("session_id", "STRING"),
    ("order_id", "STRING"),
    ("customer_segment", "STRING"),
    ("country", "STRING"),
    ("region", "STRING"),
    ("product_brand", "STRING"),
    ("discount_amount", "DOUBLE"),
    ("tax_amount", "DOUBLE"),
    ("shipping_amount", "DOUBLE"),
    ("currency", "STRING"),
    ("channel", "STRING"),
    ("device_type", "STRING"),
    ("campaign_id", "STRING"),
    ("promo_code", "STRING"),
    ("payment_method", "STRING"),
    ("payment_status", "STRING"),
    ("original_order_id", "STRING"),
    ("refund_amount", "DOUBLE"),
    ("return_reason", "STRING"),
]

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("producer_id", T.StringType()),
        T.StructField("sequence_number", T.IntegerType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("customer_id", T.IntegerType()),
        T.StructField("product_id", T.IntegerType()),
        T.StructField("product_category", T.StringType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("unit_price", T.DoubleType()),
        T.StructField("total_amount", T.DoubleType()),
        T.StructField("event_ts", T.StringType()),
        T.StructField("schema_version", T.IntegerType()),
        T.StructField("session_id", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("customer_segment", T.StringType()),
        T.StructField("country", T.StringType()),
        T.StructField("region", T.StringType()),
        T.StructField("product_brand", T.StringType()),
        T.StructField("discount_amount", T.DoubleType()),
        T.StructField("tax_amount", T.DoubleType()),
        T.StructField("shipping_amount", T.DoubleType()),
        T.StructField("currency", T.StringType()),
        T.StructField("channel", T.StringType()),
        T.StructField("device_type", T.StringType()),
        T.StructField("campaign_id", T.StringType()),
        T.StructField("promo_code", T.StringType()),
        T.StructField("payment_method", T.StringType()),
        T.StructField("payment_status", T.StringType()),
        T.StructField("original_order_id", T.StringType()),
        T.StructField("refund_amount", T.DoubleType()),
        T.StructField("return_reason", T.StringType()),
    ]
)

# --------------------------------------------------------------------------- #
# Setup
# --------------------------------------------------------------------------- #
def wait_for_kafka_admin() -> KafkaAdminClient:
    last_error: Exception | None = None

    for attempt in range(1, WAIT_FOR_KAFKA_ATTEMPTS + 1):
        admin = None
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=[
                    server.strip()
                    for server in KAFKA_BOOTSTRAP_SERVERS.split(",")
                    if server.strip()
                ],
                client_id=APP_NAME,
                request_timeout_ms=5_000,
                api_version_auto_timeout_ms=5_000,
            )
            topics = admin.list_topics()
            logger.info(
                "Kafka reachable at %s; %s topics visible",
                KAFKA_BOOTSTRAP_SERVERS,
                len(topics),
            )
            return admin
        except (NoBrokersAvailable, KafkaError) as exc:
            last_error = exc
            if admin is not None:
                admin.close()
            logger.warning(
                "Kafka not ready (attempt %s/%s): %s",
                attempt,
                WAIT_FOR_KAFKA_ATTEMPTS,
                exc,
            )
            time.sleep(WAIT_FOR_KAFKA_DELAY_SECONDS)

    raise RuntimeError(
        f"Kafka at {KAFKA_BOOTSTRAP_SERVERS} did not become reachable in time"
    ) from last_error


def ensure_topic(admin: KafkaAdminClient) -> None:
    """Verify the producer-owned topic exists before attaching the stream."""
    if KAFKA_TOPIC not in admin.list_topics():
        raise RuntimeError(
            f"Kafka topic {KAFKA_TOPIC!r} does not exist at "
            f"{KAFKA_BOOTSTRAP_SERVERS}. The producer owns topic creation; "
            "start it first or create the topic explicitly."
        )
    logger.info("Attaching to existing Kafka topic %s", KAFKA_TOPIC)


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", OUTPUT_SHUFFLE_PARTITIONS)
        .config("spark.sql.catalog.nessie.warehouse", f"s3://{S3_BUCKET}/")
        .config("spark.sql.catalog.nessie.ref", NESSIE_REF)
        .config("spark.sql.catalog.nessie.s3.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
        .config("spark.sql.join.preferSortMergeJoin","false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def build_stream(spark: SparkSession):
    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", KAFKA_STARTING_OFFSETS)
        .option("maxOffsetsPerTrigger", MAX_OFFSETS_PER_TRIGGER)
        .option(
            "failOnDataLoss",
            "true" if KAFKA_FAIL_ON_DATA_LOSS else "false",
        )
        .load()
    )

    parsed_stream = (
        raw_stream.select(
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
            F.col("payload.event_id").alias("event_id"),
            F.col("payload.producer_id").alias("producer_id"),
            F.col("payload.sequence_number").alias("sequence_number"),
            F.col("payload.event_type").alias("event_type"),
            F.col("payload.customer_id").alias("customer_id"),
            F.col("payload.product_id").alias("product_id"),
            F.col("payload.product_category").alias("product_category"),
            F.col("payload.quantity").alias("quantity"),
            F.col("payload.unit_price").alias("unit_price"),
            F.col("payload.total_amount").alias("total_amount"),
            F.col("payload.event_ts").alias("event_ts_raw"),
            F.to_timestamp(F.col("payload.event_ts")).alias("event_ts"),
            F.col("payload.schema_version").alias("schema_version"),
            F.col("payload.session_id").alias("session_id"),
            F.col("payload.order_id").alias("order_id"),
            F.col("payload.customer_segment").alias("customer_segment"),
            F.col("payload.country").alias("country"),
            F.col("payload.region").alias("region"),
            F.col("payload.product_brand").alias("product_brand"),
            F.col("payload.discount_amount").alias("discount_amount"),
            F.col("payload.tax_amount").alias("tax_amount"),
            F.col("payload.shipping_amount").alias("shipping_amount"),
            F.col("payload.currency").alias("currency"),
            F.col("payload.channel").alias("channel"),
            F.col("payload.device_type").alias("device_type"),
            F.col("payload.campaign_id").alias("campaign_id"),
            F.col("payload.promo_code").alias("promo_code"),
            F.col("payload.payment_method").alias("payment_method"),
            F.col("payload.payment_status").alias("payment_status"),
            F.col("payload.original_order_id").alias("original_order_id"),
            F.col("payload.refund_amount").alias("refund_amount"),
            F.col("payload.return_reason").alias("return_reason"),
        )
        .withColumn("ingest_ts", F.current_timestamp()))

    return (
        parsed_stream.writeStream.outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .foreachBatch(ingest_batch)
        .start()
    )

def _sql_timestamp_literal(value: datetime) -> str:
    """Render a UTC timestamp for a static SQL predicate.

    Spark returns naive datetimes in the session timezone, which is UTC here.
    Converting only when the value is tz-aware avoids applying the host's local
    offset to an already-UTC wall clock reading.
    """
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value.strftime("%Y-%m-%d %H:%M:%S.%f")


def _non_finite(column: F.Column) -> F.Column:
    return column.isNotNull() & (
        F.isnan(column) | (F.abs(column) > F.lit(DOUBLE_MAX))
    )


def _json_value_token(raw_payload: F.Column, field: str) -> F.Column:
    """Return the raw JSON token for a top-level field, or an empty string.

    Spark 3.5's from_json(..., StringType()) coerces numbers, booleans, arrays,
    and objects into strings. The token is used to enforce the original JSON
    scalar type before Spark's coercion hides it.
    """
    pattern = (
        rf'(?:^\s*\{{|,)\s*"{re.escape(field)}"\s*:\s*'
        rf"({JSON_VALUE_TOKEN})"
    )
    return F.regexp_extract(raw_payload, pattern, 1)


def _is_json_string(raw_payload: F.Column, field: str) -> F.Column:
    return _json_value_token(raw_payload, field).rlike(r'^"')


def _is_json_number(raw_payload: F.Column, field: str) -> F.Column:
    return _json_value_token(raw_payload, field).rlike(JSON_NUMBER_TOKEN)


def _is_json_integer(raw_payload: F.Column, field: str) -> F.Column:
    return _json_value_token(raw_payload, field).rlike(JSON_INTEGER_TOKEN)


def add_reject_reason_native(
    df,
    fallback_now_epoch: int,
    max_future_minutes: int = EVENT_TS_MAX_FUTURE_MINUTES,
    max_age_days: int = EVENT_TS_MAX_AGE_DAYS,
):
    raw_value = F.col("raw_value")
    raw_payload = F.col("raw_payload")
    kafka_key = F.col("kafka_key")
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
    kafka_timestamp = F.col("kafka_timestamp")

    schema_version = F.col("schema_version")
    session_id = F.col("session_id")
    order_id = F.col("order_id")
    customer_segment = F.col("customer_segment")
    country = F.col("country")
    region = F.col("region")
    product_brand = F.col("product_brand")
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
    trimmed = F.regexp_replace(raw_payload, r"^\s+|\s+$", "")
    starts_object = F.substring(trimmed, 1, 1) == "{"
    starts_array = F.substring(trimmed, 1, 1) == "["
    valid_array = F.from_json(
        raw_payload, T.ArrayType(T.StringType()), JSON_OPTIONS
    ).isNotNull()
    valid_scalar = trimmed.rlike(SCALAR_JSON)
    object_ok = keys.isNotNull() & payload.isNotNull()

    # Validation must be replay-stable. Kafka's record timestamp is the time
    # source here; the batch clock is only a fallback for records that have no
    # usable broker timestamp. current_timestamp() would change on replay and
    # could move the same event between events and events_rejected.
    fallback_now = F.lit(
        datetime.fromtimestamp(fallback_now_epoch, tz=timezone.utc)
    )
    validation_now = F.when(
        kafka_timestamp.isNotNull()
        & (kafka_timestamp >= F.lit(datetime(1970, 1, 1, tzinfo=timezone.utc))),
        kafka_timestamp,
    ).otherwise(fallback_now)

    future_limit = validation_now + F.expr(
        f"INTERVAL {int(max_future_minutes)} MINUTES"
    )
    age_limit = validation_now - F.expr(f"INTERVAL {int(max_age_days)} DAYS")

    is_v2 = schema_version == F.lit(2)
    base_required = F.array(*[F.lit(field) for field in BASE_REQUIRED_FIELDS])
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

    # Encoding / JSON shape
    add(raw_value.isNull(), "null_payload")
    add(F.length(raw_value) == 0, "empty_payload")
    add(F.hex(raw_value).rlike("(?i)^EFBBBF"), "utf8_bom")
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

    # Kafka transport integrity: a record without a broker timestamp cannot be
    # assigned to a day partition in bronze, so reject it to the DLQ.
    add(kafka_timestamp.isNull(), "missing_kafka_timestamp")

    # Schema version. A present but NULL version is invalid; a missing one is
    # handled by the required-field checks below.
    add(
        object_ok
        & F.array_contains(keys, "schema_version")
        & schema_version.isNull(),
        "invalid_schema_version",
    )
    add(
        object_ok
        & schema_version.isNotNull()
        & ~_is_json_integer(raw_payload, "schema_version"),
        "invalid_schema_version",
    )
    add(
        schema_version.isNotNull() & ~schema_version.isin(1, 2),
        "invalid_schema_version",
    )

    # Missing / extra fields
    add(object_ok & F.array_contains(missing_keys, "event_id"), "missing_event_id")
    add(object_ok & F.array_contains(missing_keys, "event_ts"), "missing_event_ts")
    add(
        object_ok & F.array_contains(missing_keys, "producer_id"),
        "missing_producer_id",
    )
    add(
        object_ok & F.array_contains(missing_keys, "event_type"),
        "missing_event_type",
    )
    add(
        object_ok & F.array_contains(missing_keys, "product_category"),
        "missing_product_category",
    )
    add(object_ok & (F.size(missing_keys) > 0), "missing_required_fields")
    add(object_ok & (F.size(extra_keys) > 0), "extra_fields")

    # event_id
    add(
        object_ok
        & event_id.isNotNull()
        & ~_is_json_string(raw_payload, "event_id"),
        "invalid_event_id",
    )
    add(event_id.isNull(), "missing_event_id")
    add(event_id == "", "invalid_event_id")
    add(F.length(event_id) > MAX_EVENT_ID_LENGTH, "event_id_too_long")
    add(event_id.rlike(CONTROL_CHARACTERS), "event_id_control_characters")

    # producer_id
    add(
        object_ok
        & producer_id.isNotNull()
        & ~_is_json_string(raw_payload, "producer_id"),
        "invalid_producer_id",
    )
    add(
        producer_id.isNull() | (F.length(producer_id) == 0),
        "invalid_producer_id",
    )

    # sequence_number
    add(
        object_ok
        & sequence_number.isNotNull()
        & ~_is_json_integer(raw_payload, "sequence_number"),
        "invalid_sequence_number",
    )
    add(sequence_number.isNull(), "invalid_sequence_number")
    add(sequence_number <= 0, "non_positive_sequence_number")

    # event_type
    add(
        object_ok
        & event_type.isNotNull()
        & ~_is_json_string(raw_payload, "event_type"),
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

    # customer_id / product_id
    add(
        object_ok
        & customer_id.isNotNull()
        & ~_is_json_integer(raw_payload, "customer_id"),
        "invalid_customer_id",
    )
    add(customer_id.isNull(), "invalid_customer_id")
    add(customer_id <= 0, "non_positive_customer_id")
    add(
        object_ok
        & product_id.isNotNull()
        & ~_is_json_integer(raw_payload, "product_id"),
        "invalid_product_id",
    )
    add(product_id.isNull(), "invalid_product_id")
    add(product_id <= 0, "non_positive_product_id")

    # product_category
    add(
        object_ok
        & product_category.isNotNull()
        & ~_is_json_string(raw_payload, "product_category"),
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

    # quantity
    quantity_is_number = _is_json_number(raw_payload, "quantity")
    quantity_is_integer = _is_json_integer(raw_payload, "quantity")
    add(quantity.isNotNull() & ~quantity_is_number, "invalid_quantity")
    add(
        quantity.isNotNull()
        & quantity_is_number
        & ~quantity_is_integer,
        "fractional_quantity",
    )
    add(quantity.isNull(), "invalid_quantity")
    add(quantity <= 0, "non_positive_quantity")

    # unit_price
    add(
        unit_price.isNotNull()
        & ~_is_json_number(raw_payload, "unit_price"),
        "invalid_unit_price",
    )
    add(unit_price.isNull(), "invalid_unit_price")
    add(_non_finite(unit_price), "non_finite_unit_price")
    add(unit_price <= 0, "non_positive_unit_price")

    # total_amount
    add(
        total_amount.isNotNull()
        & ~_is_json_number(raw_payload, "total_amount"),
        "invalid_total_amount",
    )
    add(total_amount.isNull(), "invalid_total_amount")
    add(_non_finite(total_amount), "non_finite_total_amount")
    add(total_amount <= 0, "non_positive_total_amount")

    # v2 required string fields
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
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~_is_json_string(raw_payload, field),
            f"invalid_{field}",
        )
        add(
            is_v2 & (column.isNull() | (F.length(column) == 0)),
            f"invalid_{field}",
        )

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
        is_v2 & device_type.isNotNull() & ~device_type.isin(*ALLOWED_DEVICE_TYPES),
        "unknown_device_type",
    )
    add(
        is_v2
        & payment_method.isNotNull()
        & ~payment_method.isin(*ALLOWED_PAYMENT_METHODS),
        "unknown_payment_method",
    )

    # v2 money fields
    for field in ("discount_amount", "tax_amount", "shipping_amount"):
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~_is_json_number(raw_payload, field),
            f"invalid_{field}",
        )
        add(is_v2 & column.isNull(), f"invalid_{field}")
        add(is_v2 & _non_finite(column), f"non_finite_{field}")
        add(is_v2 & (column < 0), f"negative_{field}")

    # v2 optional string fields
    for field in (
        "campaign_id",
        "promo_code",
        "original_order_id",
        "return_reason",
        "payment_status",
    ):
        column = F.col(field)
        add(
            is_v2
            & column.isNotNull()
            & ~_is_json_string(raw_payload, field),
            f"invalid_{field}",
        )

    # refunds
    is_refund = event_type == F.lit("refund")
    add(
        is_refund
        & original_order_id.isNotNull()
        & ~_is_json_string(raw_payload, "original_order_id"),
        "invalid_original_order_id",
    )
    add(
        is_refund
        & (original_order_id.isNull() | (F.length(original_order_id) == 0)),
        "invalid_original_order_id",
    )
    add(
        is_refund
        & refund_amount.isNotNull()
        & ~_is_json_number(raw_payload, "refund_amount"),
        "invalid_refund_amount",
    )
    add(is_refund & refund_amount.isNull(), "invalid_refund_amount")
    add(is_refund & _non_finite(refund_amount), "non_finite_refund_amount")
    add(is_refund & (refund_amount <= 0), "non_positive_refund_amount")
    add(
        is_refund
        & refund_amount.isNotNull()
        & total_amount.isNotNull()
        & (F.abs(refund_amount - total_amount) > F.lit(TOTAL_AMOUNT_TOLERANCE)),
        "inconsistent_refund_amount",
    )

    v1_expected_total = F.round(quantity * unit_price, 2)
    v2_expected_total = F.round(
        quantity * unit_price - discount_amount + tax_amount + shipping_amount,
        2,
    )
    expected_total = F.when(is_v2, v2_expected_total).otherwise(v1_expected_total)
    add(
        quantity.isNotNull()
        & unit_price.isNotNull()
        & total_amount.isNotNull()
        & (F.abs(total_amount - expected_total) > F.lit(TOTAL_AMOUNT_TOLERANCE)),
        "inconsistent_total_amount",
    )

    # event_ts
    add(
        event_ts_raw.isNotNull()
        & ~_is_json_string(raw_payload, "event_ts"),
        "wrong_type_event_ts",
    )
    add(event_ts_raw.isNull(), "missing_event_ts")
    add(event_ts_raw == "", "empty_event_ts")
    add(event_ts_raw.rlike(DATE_ONLY), "event_ts_date_only")
    add(event_ts_raw.rlike(DIGITS), "event_ts_epoch_millis")
    add(event_ts_raw.rlike(NAIVE_ISO), "event_ts_missing_timezone")
    add(
        event_ts_raw.isNotNull() & ~event_ts_raw.rlike(ISO_WITH_TZ),
        "unparseable_event_ts",
    )
    add(
        event_ts_raw.rlike(ISO_WITH_TZ) & event_ts.isNull(),
        "event_ts_invalid_calendar",
    )
    add(event_ts > future_limit, "event_ts_in_future")
    add(event_ts < age_limit, "event_ts_too_old")

    # Kafka key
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

def ensure_table_columns(
    spark: SparkSession,
    table: str,
    columns: list[tuple[str, str]],
) -> None:
    existing = set(spark.table(table).columns)
    missing = [(name, dtype) for name, dtype in columns if name not in existing]
    if not missing:
        return
    ddl = ", ".join(f"{name} {dtype}" for name, dtype in missing)
    logger.info("Adding columns to %s: %s", table, ", ".join(name for name, _ in missing))
    spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({ddl})")


def ensure_target_table(spark: SparkSession) -> None:
    logger.info("Ensuring namespace and Iceberg tables exist")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {FULL_TABLE_NAME} (
            event_id STRING,
            producer_id STRING,
            sequence_number INT,
            event_type STRING,
            customer_id INT,
            product_id INT,
            product_category STRING,
            quantity INT,
            unit_price DOUBLE,
            total_amount DOUBLE,
            event_ts TIMESTAMP,
            kafka_key STRING,
            kafka_topic STRING,
            kafka_partition INT,
            kafka_offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingest_ts TIMESTAMP,
            raw_payload STRING,
            schema_version INT,
            session_id STRING,
            order_id STRING,
            customer_segment STRING,
            country STRING,
            region STRING,
            product_brand STRING,
            discount_amount DOUBLE,
            tax_amount DOUBLE,
            shipping_amount DOUBLE,
            currency STRING,
            channel STRING,
            device_type STRING,
            campaign_id STRING,
            promo_code STRING,
            payment_method STRING,
            payment_status STRING,
            original_order_id STRING,
            refund_amount DOUBLE,
            return_reason STRING
        )
        USING iceberg
        PARTITIONED BY (days(event_ts))
        TBLPROPERTIES (
            'format-version'='2',
            'gc.enabled'='true',
            'write.format.default'='parquet',
            'write.parquet.compression-codec'='zstd',
            'write.target-file-size-bytes'='134217728',
            'write.distribution-mode'='hash',
            'write.delete.mode'='merge-on-read',
            'write.update.mode'='merge-on-read',
            'write.merge.mode'='merge-on-read',
            'write.spark.fanout.enabled'='true'
        )
        """
    )
    ensure_table_columns(spark, FULL_TABLE_NAME, V2_COLUMN_DDL)
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {FULL_RAW_TABLE} (
            kafka_topic     STRING,
            kafka_key       STRING,
            kafka_partition INT,
            kafka_offset    BIGINT,
            kafka_timestamp TIMESTAMP,
            raw_value       BINARY,
            ingest_ts       TIMESTAMP,
            batch_id        BIGINT
        )
        USING iceberg
        PARTITIONED BY (days(kafka_timestamp))
        TBLPROPERTIES (
            'format-version'='2',
            'gc.enabled'='true',
            'write.format.default'='parquet',
            'write.parquet.compression-codec'='zstd',
            'write.delete.mode'='merge-on-read',
            'write.update.mode'='merge-on-read',
            'write.merge.mode'='merge-on-read'
        )
        """
    )
    spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {REJECTED_TABLE} (
                reject_reason   STRING,
                kafka_topic     STRING,
                kafka_key       STRING,
                kafka_partition INT,
                kafka_offset    BIGINT,
                kafka_timestamp TIMESTAMP,
                raw_payload     STRING,
                rejected_ts     TIMESTAMP,
                batch_id        BIGINT
            )
            USING iceberg
            PARTITIONED BY (days(kafka_timestamp))
            TBLPROPERTIES (
                'format-version'='2',
                'gc.enabled'='true',
                'write.format.default'='parquet',
                'write.parquet.compression-codec'='zstd',
                'write.target-file-size-bytes'='134217728',
                'write.distribution-mode'='hash',
                'write.delete.mode'='merge-on-read',
                'write.update.mode'='merge-on-read',
                'write.merge.mode'='merge-on-read'
            )

            """
        )



# --------------------------------------------------------------------------- #
# Batch processing
# --------------------------------------------------------------------------- #
def write_bronze(batch_df, batch_id: int) -> None:
    """Write Kafka records with a broker timestamp to the raw audit table.

    Records with a NULL kafka_timestamp cannot be assigned to a day partition;
    they are skipped here and routed to the rejected table by ingest_batch.
    Duplicates on Kafka coordinates are collapsed within the batch, and the
    MERGE keeps replayed batches idempotent on (topic, partition, offset).
    """
    session = batch_df.sparkSession
    view = f"bronze_batch_{batch_id}"

    stats = batch_df.agg(
        F.count(F.lit(1)).alias("n"),
        F.count(F.col("kafka_timestamp")).alias("ts_count"),
        F.min("kafka_timestamp").alias("min_ts"),
        F.max("kafka_timestamp").alias("max_ts"),
    ).first()

    if stats["n"] == 0:
        return None

    skipped = stats["n"] - stats["ts_count"]
    if skipped:
        logger.warning(
            "Batch %s: %s record(s) have a NULL kafka_timestamp; "
            "routing them to the rejected table",
            batch_id,
            skipped,
        )
    if stats["ts_count"] == 0:
        return None

    lower = stats["min_ts"].replace(hour=0, minute=0, second=0, microsecond=0)
    upper = (
        stats["max_ts"].replace(hour=0, minute=0, second=0, microsecond=0)
        + timedelta(days=1)
    )
    bronze_df = batch_df.filter(F.col("kafka_timestamp").isNotNull())
    out = bronze_df.withColumn("batch_id", F.lit(batch_id).cast("bigint"))
    out.createOrReplaceTempView(view)
    try:
        # Deduplicate within the batch and keep replays idempotent via MERGE.
        session.sql(f"""
        MERGE INTO {FULL_RAW_TABLE} AS target
        USING (
            SELECT kafka_topic,
            kafka_key,
            kafka_partition,
            kafka_offset,
            kafka_timestamp,
            raw_value,
            ingest_ts,
            batch_id
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY kafka_topic, kafka_partition, kafka_offset
                        ORDER BY kafka_timestamp ASC
                    ) AS rn
                FROM {view}
            ) s0
            WHERE s0.rn = 1
        ) AS source
        ON  target.kafka_topic     = source.kafka_topic
        AND target.kafka_partition = source.kafka_partition
        AND target.kafka_offset    = source.kafka_offset
        AND target.kafka_timestamp = source.kafka_timestamp
        AND target.kafka_timestamp >= TIMESTAMP '{_sql_timestamp_literal(lower)}'
        AND target.kafka_timestamp <  TIMESTAMP '{_sql_timestamp_literal(upper)}'
        WHEN NOT MATCHED THEN
            INSERT (
                kafka_topic, kafka_key, kafka_partition, kafka_offset,
                kafka_timestamp, raw_value, ingest_ts, batch_id
            )
            VALUES (
                source.kafka_topic, source.kafka_key, source.kafka_partition,
                source.kafka_offset, source.kafka_timestamp, source.raw_value,
                source.ingest_ts, source.batch_id
            )""")
    except Exception:
        logger.exception("Failed to merge bronze batch %s", batch_id)
        raise
    finally:
        session.catalog.dropTempView(view)

def write_rejected(rejected_df, batch_id: int) -> None:
    """Append rejected records to the dead-letter table.

    Duplicates on Kafka coordinates are collapsed within the batch. Cross-replay
    duplicates are intentionally left in place for the daily deduplication job,
    which hashes business records and keeps the first occurrence.
    """
    session = rejected_df.sparkSession
    view = f"rejected_batch_{batch_id}"

    out = rejected_df.select(
        "reject_reason",
        "kafka_topic",
        "kafka_key",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_payload",
        F.current_timestamp().alias("rejected_ts"),
        F.lit(batch_id).cast("bigint").alias("batch_id"),
    )

    insert_columns = """
        reject_reason, kafka_topic, kafka_key, kafka_partition, kafka_offset,
        kafka_timestamp, raw_payload, rejected_ts, batch_id
    """
    insert_values = """
        s.reject_reason, s.kafka_topic, s.kafka_key, s.kafka_partition,
        s.kafka_offset, s.kafka_timestamp, s.raw_payload, s.rejected_ts, s.batch_id
    """

    try:
        out.createOrReplaceTempView(view)
        # Cross-replay dedupe is handled by the daily business-record hashing job.
        session.sql(
            f"""
            INSERT INTO {REJECTED_TABLE} ({insert_columns})
            SELECT {insert_values}
            FROM (
                SELECT *,
                    ROW_NUMBER() OVER (
                        PARTITION BY kafka_topic,
                                        kafka_partition,
                                        kafka_offset
                        ORDER BY rejected_ts ASC
                    ) AS rn
                FROM {view}
            ) AS s
            WHERE s.rn = 1
            """
        )
    except Exception:
        logger.exception(
            "Inserting rejected data failed on batch %s",
            batch_id,
        )
        raise
    finally:
        session.catalog.dropTempView(view)

def ingest_batch(batch_df, batch_id: int) -> None:
    batch_df = batch_df.persist()
    session = batch_df.sparkSession
    classified = None
    incoming = None
    try:
        if batch_df.isEmpty():
            logger.info("Batch %s is empty, skipping", batch_id)
            return

        write_bronze(batch_df, batch_id)

        fallback_now_epoch = int(time.time())

        classified = add_reject_reason_native(
            batch_df,
            fallback_now_epoch=fallback_now_epoch,
            max_future_minutes=EVENT_TS_MAX_FUTURE_MINUTES,
            max_age_days=EVENT_TS_MAX_AGE_DAYS,
        )
        duplicate_window = Window.partitionBy("event_id").orderBy(
             F.col("reject_reason").isNull().desc(),   # valid rows before rejected rows
             F.col("event_ts").desc_nulls_last(),      # newest event wins
             F.col("kafka_timestamp").desc_nulls_last(),
             F.col("kafka_topic").desc_nulls_last(),
             F.col("kafka_partition").desc_nulls_last(),
             F.col("kafka_offset").desc_nulls_last(),  # deterministic tie-breaker
        )
        classified = (
            classified.withColumn(
                "_duplicate_rn", F.row_number().over(duplicate_window)
            ).withColumn(
            "reject_reason",
            F.when(F.col("reject_reason").isNull() & F.col("event_id").isNull(), "missing_event_id")
            .when(F.col("reject_reason").isNull() & (F.col("_duplicate_rn") > 1), "duplicate_event_id")
            .when(F.col("reject_reason").isNull() & F.col("event_ts").isNull(), "unparseable_event_ts")
            .otherwise(F.col("reject_reason")),
        )
        ).persist()

        write_rejected(
            classified.filter(F.col("reject_reason").isNotNull()),
            batch_id,
        )
        valid = classified.filter("reject_reason IS NULL").filter(
            F.col("event_id").isNotNull()
        )
        incoming = valid.select(*TARGET_COLUMNS).persist()

        stats = incoming.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.max("event_ts").alias("max_ts"),
            F.min("event_ts").alias("min_ts")
        ).first()

        if stats["row_count"] == 0:
            logger.info("Batch %s: no valid rows after filtering", batch_id)
            return

        max_ts = stats["max_ts"]
        if max_ts is None:
            logger.warning("Batch %s: no usable event_ts; skipping merge", batch_id)
            return

        # Anchor the merge window to the oldest event in the batch so
        # late-arriving duplicates can still match existing rows.
        window_start = stats["min_ts"] - timedelta(
            days=SILVER_MERGE_LOOKBACK_DAYS
        )
        window_end = max_ts + timedelta(
            minutes=SILVER_MERGE_FUTURE_TOLERANCE_MINUTES
        )

        insert_columns = """
            event_id, producer_id, sequence_number, event_type, customer_id,
            product_id, product_category, quantity, unit_price, total_amount,
            event_ts, kafka_key, kafka_topic, kafka_partition, kafka_offset,
            kafka_timestamp, ingest_ts, raw_payload, schema_version, session_id,
            order_id, customer_segment, country, region, product_brand,
            discount_amount, tax_amount, shipping_amount, currency, channel,
            device_type, campaign_id, promo_code, payment_method,
            payment_status, original_order_id, refund_amount, return_reason
        """
        insert_values = """
            source.event_id, source.producer_id, source.sequence_number,
            source.event_type, source.customer_id, source.product_id,
            source.product_category, source.quantity, source.unit_price,
            source.total_amount, source.event_ts, source.kafka_key,
            source.kafka_topic, source.kafka_partition, source.kafka_offset,
            source.kafka_timestamp, source.ingest_ts, source.raw_payload,
            source.schema_version, source.session_id, source.order_id,
            source.customer_segment, source.country, source.region,
            source.product_brand, source.discount_amount, source.tax_amount,
            source.shipping_amount, source.currency, source.channel,
            source.device_type, source.campaign_id, source.promo_code,
            source.payment_method, source.payment_status,
            source.original_order_id, source.refund_amount, source.return_reason
        """

        view = f"incoming_events_batch_{batch_id}"
        incoming.createOrReplaceTempView(view)
        try:
            session.sql(
                f"""
                MERGE INTO {FULL_TABLE_NAME} AS target
                USING {view} AS source
                ON  target.event_id = source.event_id
                AND target.event_ts >= TIMESTAMP '{_sql_timestamp_literal(window_start)}'
                AND target.event_ts <= TIMESTAMP '{_sql_timestamp_literal(window_end)}'
                WHEN MATCHED AND source.event_ts > target.event_ts THEN UPDATE SET 
                    target.event_id = source.event_id,
                    target.producer_id = source.producer_id,
                    target.sequence_number = source.sequence_number,
                    target.event_type = source.event_type,
                    target.customer_id = source.customer_id,
                    target.product_id = source.product_id,
                    target.product_category = source.product_category,
                    target.quantity = source.quantity,
                    target.unit_price = source.unit_price,
                    target.total_amount = source.total_amount,
                    target.event_ts = source.event_ts,
                    target.kafka_key = source.kafka_key,
                    target.kafka_topic = source.kafka_topic,
                    target.kafka_partition = source.kafka_partition,
                    target.kafka_offset = source.kafka_offset,
                    target.kafka_timestamp = source.kafka_timestamp,
                    target.raw_payload = source.raw_payload,
                    target.schema_version = source.schema_version,
                    target.session_id = source.session_id,
                    target.order_id = source.order_id,
                    target.customer_segment = source.customer_segment,
                    target.country = source.country,
                    target.region = source.region,
                    target.product_brand = source.product_brand,
                    target.discount_amount = source.discount_amount,
                    target.tax_amount = source.tax_amount,
                    target.shipping_amount = source.shipping_amount,
                    target.currency = source.currency,
                    target.channel = source.channel,
                    target.device_type = source.device_type,
                    target.campaign_id = source.campaign_id,
                    target.promo_code = source.promo_code,
                    target.payment_method = source.payment_method,
                    target.payment_status = source.payment_status,
                    target.original_order_id = source.original_order_id,
                    target.refund_amount = source.refund_amount,
                    target.return_reason = source.return_reason,
                    target.ingest_ts = source.ingest_ts
                WHEN NOT MATCHED THEN
                    INSERT ({insert_columns})
                    VALUES ({insert_values})
                """
            )
        finally:
            session.catalog.dropTempView(view)
    finally:
        if classified is not None:
            classified.unpersist()
        if incoming is not None:
            incoming.unpersist()
        batch_df.unpersist()






def main() -> None:
    admin = wait_for_kafka_admin()
    try:
        ensure_topic(admin)
    finally:
        admin.close()

    spark = build_spark()
    try:
        ensure_target_table(spark)
        query = build_stream(spark)

        try:
            query.awaitTermination()
        except KeyboardInterrupt:
            logger.info("Stopping streaming query")
        finally:
            query.stop()
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
