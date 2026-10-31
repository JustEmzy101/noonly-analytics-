import logging
import os
import socket
import sys
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from payload_validation import (
    ALLOWED_EVENT_TYPES,
    ALLOWED_PRODUCT_CATEGORIES,
    MAX_EVENT_ID_LENGTH,
    REQUIRED_FIELDS,
    TOTAL_AMOUNT_TOLERANCE,
)
from kafka import KafkaAdminClient
from kafka.admin import NewTopic
from kafka.errors import KafkaError, NoBrokersAvailable, TopicAlreadyExistsError, UnknownTopicOrPartitionError

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger("spark-kafka-to-iceberg")

# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #
APP_NAME = os.getenv("SPARK_APP_NAME", "spark-kafka-to-iceberg")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "events")
KAFKA_STARTING_OFFSETS = os.getenv("KAFKA_STARTING_OFFSETS", "earliest")
MAX_OFFSETS_PER_TRIGGER = os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "30 seconds")
ICEBERG_CATALOG = os.getenv("ICEBERG_CATALOG", "nessie")
ICEBERG_NAMESPACE = os.getenv("ICEBERG_NAMESPACE", "streaming")
ICEBERG_TABLE = os.getenv("ICEBERG_TABLE", "events")
ICEBERG_RAW_TABLE = os.getenv("ICEBERG_RAW_TABLE", "events_raw")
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

MERGE_TOLERANCE_DAYS = int(os.getenv("MERGE_TOLERANCE_DAYS", "1"))
EVENT_TS_MAX_FUTURE_MINUTES = int(os.getenv("EVENT_TS_MAX_FUTURE_MINUTES", "5"))
EVENT_TS_MAX_AGE_DAYS = int(os.getenv("EVENT_TS_MAX_AGE_DAYS", "30"))
COMPACT_EVERY = int(os.getenv("COMPACT_EVERY_N_BATCHES", "10"))    # ~5 min at 30s
SNAPSHOT_EXPIRE_MINUTES = int(os.getenv("SNAPSHOT_EXPIRE_MINUTES", "30"))
SNAPSHOT_RETAIN_LAST = int(os.getenv("SNAPSHOT_RETAIN_LAST", "2"))
ORPHAN_CLEANUP_INTERVAL_SECONDS = int(os.getenv("ORPHAN_CLEANUP_INTERVAL_SECONDS", "7200"))
ORPHAN_OLDER_THAN_MINUTES = int(os.getenv("ORPHAN_OLDER_THAN_MINUTES", "120"))

FULL_TABLE_NAME = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_TABLE}"
FULL_RAW_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.{ICEBERG_RAW_TABLE}"
REJECTED_TABLE = f"{ICEBERG_CATALOG}.{ICEBERG_NAMESPACE}.events_rejected"
PROC_TABLE = f"{ICEBERG_NAMESPACE}.{ICEBERG_TABLE}"  # for CALL procedures
PROC_RAW_TABLE = f"{ICEBERG_NAMESPACE}.{ICEBERG_RAW_TABLE}"
PROC_REJECTED_TABLE = f"{ICEBERG_NAMESPACE}.events_rejected"
MAINTENANCE_TABLES = (
    (PROC_TABLE, True),
    (PROC_RAW_TABLE, False),
    (PROC_REJECTED_TABLE, False),
)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType(), False),
        T.StructField("producer_id", T.StringType(), True),
        T.StructField("sequence_number", T.IntegerType(), True),
        T.StructField("event_type", T.StringType(), True),
        T.StructField("customer_id", T.IntegerType(), True),
        T.StructField("product_id", T.IntegerType(), True),
        T.StructField("product_category", T.StringType(), True),
        T.StructField("quantity", T.IntegerType(), True),
        T.StructField("unit_price", T.DoubleType(), True),
        T.StructField("total_amount", T.DoubleType(), True),
        T.StructField("event_ts", T.StringType(), True),
    ]
)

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
DOUBLE_MAX = 1.7976931348623157e308

TARGET_COLUMNS = [
    "event_id", "producer_id", "sequence_number", "event_type", "customer_id",
    "product_id", "product_category", "quantity", "unit_price", "total_amount",
    "event_ts", "kafka_key","kafka_topic", "kafka_partition", "kafka_offset",
    "kafka_timestamp", "ingest_ts", "raw_payload",
]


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
    try:
        if KAFKA_TOPIC in admin.list_topics():
            logger.info("Topic %s already exists", KAFKA_TOPIC)
            return

    except UnknownTopicOrPartitionError:
        logger.error("topic %s doesn't exist, Exiting Spark App", KAFKA_TOPIC)
        sys.exit(1)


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
        .option("failOnDataLoss", "false")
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
        )
        .withColumn("ingest_ts", F.current_timestamp()))

    return (
        parsed_stream.writeStream.outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .foreachBatch(process_batch)
        .start()
    )

# TODO(native-validator): No Python UDF is used here. The checks below are
# Spark-native approximations of payload_validation.classify_payload(). The
# remaining gaps are:
#
# 1. Strict JSON scalar types. from_json coerces values, so the original JSON
#    token type is lost:
#      {"customer_id": "4321"} -> 4321   (Python: invalid_customer_id)
#      {"quantity": 1.0}       -> 1      (Python: fractional_quantity)
#      {"event_id": 123}       -> "123"  (Python: invalid_event_id)
#    Booleans can be coerced too. Native Spark 3.5 has no Variant/try_parse_json
#    that preserves the source token type.
# 2. JSON shape. invalid_json, json_array and json_scalar are approximated by
#    probing from_json with struct/array schemas and a scalar regex. Malformed
#    arrays, trailing tokens and some permissive-parser cases can map to a
#    different reason than Python's json.loads.
# 3. Duplicate keys. Only top-level duplicates are detected. Nested duplicate
#    keys are not. Verify that json_object_keys preserves duplicate field names
#    on Spark 3.5.9 before relying on this check.
# 4. invalid_utf8 uses an encode/decode round-trip heuristic. It needs parity
#    tests; a strict JVM parser is authoritative.
# 5. event_ts. Python datetime.fromisoformat accepts more ISO-8601 forms than
#    the regexes below (for example +0000 and +00). Spark to_timestamp may also
#    normalize invalid dates such as 2026-02-30. Non-string event_ts values can
#    become null or a string before validation, turning wrong_type_event_ts into
#    missing_event_ts or event_ts_epoch_millis.
# 6. Integer fields. Spark IntegerType can overflow or coerce numeric strings;
#    Python ints are arbitrary precision and _is_int rejects floats/booleans.
# 7. fractional_quantity. 1.0 is detected from the raw token, but a string such
#    as "1.5" returns fractional_quantity instead of invalid_quantity.
# 8. validation_error has no native equivalent because native expressions do not
#    raise per-row Python exceptions.
#
# Recommended path:
# - If exact reason-for-reason parity is required, implement a Java/Scala UDF
#   with Jackson STRICT_DUPLICATE_DETECTION, explicit JSON token-type checks and
#   java.time parsing. Register it with spark.udf.registerJavaFunction and add
#   the jar to Dockerfile.spark. It still runs per row but avoids Py4J and Python
#   worker serialization.
# - If approximate parity is acceptable, keep this native path and add a parity
#   test that compares classify_payload() with this expression over
#   producer/app.py ALL_INVALID_PATTERNS plus edge cases.
# - Spark 4.0 adds is_valid_utf8/try_parse_json/variant, which helps with UTF-8
#   and JSON validity but does not fully solve scalar-type coercion.
# - This path parses JSON up to three times per row (object in build_stream, keys
#   and array here). If profiling shows this matters, parse once in a JVM UDF.


def _non_finite(column: F.Column) -> F.Column:
    return column.isNotNull() & (
        F.isnan(column) | (F.abs(column) > F.lit(DOUBLE_MAX))
    )


def add_reject_reason_native(
    df,
    now_epoch: int,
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

    keys = F.json_object_keys(raw_payload)
    trimmed = F.regexp_replace(raw_payload, r"^\s+|\s+$", "")
    starts_object = F.substring(trimmed, 1, 1) == "{"
    starts_array = F.substring(trimmed, 1, 1) == "["
    valid_array = F.from_json(
        raw_payload, T.ArrayType(T.StringType()), JSON_OPTIONS
    ).isNotNull()
    valid_scalar = trimmed.rlike(SCALAR_JSON)
    object_ok = keys.isNotNull() & payload.isNotNull()

    quantity_text = F.get_json_object(raw_payload, "$.quantity")
    quantity_double = quantity_text.cast("double")
    fractional_quantity = (
        quantity_text.isNotNull()
        & quantity_double.isNotNull()
        & (
            ((quantity_double % F.lit(1.0)) != 0)
            | quantity_text.rlike(r"[.eE]")
        )
    )

    now = F.lit(datetime.fromtimestamp(now_epoch, tz=timezone.utc))
    future_limit = now + F.expr(f"INTERVAL {int(max_future_minutes)} MINUTES")
    age_limit = now - F.expr(f"INTERVAL {int(max_age_days)} DAYS")

    required_keys = F.array(*[F.lit(field) for field in REQUIRED_FIELDS])
    missing_keys = F.array_except(required_keys, keys)
    extra_keys = F.array_except(keys, required_keys)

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
    add(event_id.isNull(), "missing_event_id")
    add(event_id == "", "invalid_event_id")
    add(F.length(event_id) > MAX_EVENT_ID_LENGTH, "event_id_too_long")
    add(event_id.rlike(CONTROL_CHARACTERS), "event_id_control_characters")

    # producer_id
    add(
        producer_id.isNull() | (F.length(producer_id) == 0),
        "invalid_producer_id",
    )

    # sequence_number
    add(sequence_number.isNull(), "invalid_sequence_number")
    add(sequence_number <= 0, "non_positive_sequence_number")

    # event_type
    add(
        event_type.isNull() | (F.length(event_type) == 0),
        "invalid_event_type",
    )
    add(
        event_type.isNotNull() & ~event_type.isin(*ALLOWED_EVENT_TYPES),
        "unknown_event_type",
    )

    # customer_id / product_id
    add(customer_id.isNull(), "invalid_customer_id")
    add(customer_id <= 0, "non_positive_customer_id")
    add(product_id.isNull(), "invalid_product_id")
    add(product_id <= 0, "non_positive_product_id")

    # product_category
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
    add(fractional_quantity, "fractional_quantity")
    add(quantity.isNull(), "invalid_quantity")
    add(quantity <= 0, "non_positive_quantity")

    # unit_price
    add(unit_price.isNull(), "invalid_unit_price")
    add(_non_finite(unit_price), "non_finite_unit_price")
    add(unit_price <= 0, "non_positive_unit_price")

    # total_amount
    add(total_amount.isNull(), "invalid_total_amount")
    add(_non_finite(total_amount), "non_finite_total_amount")
    add(total_amount <= 0, "non_positive_total_amount")
    add(
        quantity.isNotNull()
        & unit_price.isNotNull()
        & total_amount.isNotNull()
        & (
            F.abs(total_amount - F.round(quantity * unit_price, 2))
            > TOTAL_AMOUNT_TOLERANCE
        ),
        "inconsistent_total_amount",
    )

    # event_ts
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
            raw_payload STRING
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
            'write.merge.mode'='merge-on-read'
        )
        """
    )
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
        PARTITIONED BY (days(ingest_ts))
        TBLPROPERTIES (
            'format-version'='2',
            'gc.enabled'='true',
            'write.parquet.compression-codec'='zstd',
            'write.distribution-mode'='hash'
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
        PARTITIONED BY (days(rejected_ts))
        TBLPROPERTIES (
            'format-version'='2',
            'gc.enabled'='true',
            'write.parquet.compression-codec'='zstd'
        )
        """
    )
    # Nessie sets gc.enabled=false as a catalog default. This demo does not
    # rely on old Nessie history and needs Iceberg's expire/orphan procedures,
    # so opt in explicitly on existing tables as well as newly created ones.
    for table_name in (FULL_TABLE_NAME, FULL_RAW_TABLE, REJECTED_TABLE):
        row = spark.sql(f"SHOW TBLPROPERTIES {table_name} ('gc.enabled')").first()
        if row is None or row["value"] != "true":
            spark.sql(
                f"ALTER TABLE {table_name} SET TBLPROPERTIES ('gc.enabled'='true')"
            )


# --------------------------------------------------------------------------- #
# Batch processing
# --------------------------------------------------------------------------- #
def write_bronze(batch_df, batch_id: int) -> None:
    """Persist every Kafka record before validation, keyed by Kafka coordinates."""
    out = batch_df.select(
        "kafka_topic",
        "kafka_key",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        "raw_value",
        "ingest_ts",
        F.lit(batch_id).cast("bigint").alias("batch_id"),
    ).persist()

    session = out.sparkSession
    view = f"bronze_batch_{batch_id}"
    
    try:
        view_created = False
        out.createOrReplaceTempView(view)
        view_created=True
        session.sql(
            f"""
            MERGE INTO {FULL_RAW_TABLE} AS t
            USING {view} AS s
            ON  t.kafka_topic     = s.kafka_topic
            AND t.kafka_partition = s.kafka_partition
            AND t.kafka_offset    = s.kafka_offset
            AND t.ingest_ts >= s.ingest_ts - INTERVAL 2 DAYS
            WHEN NOT MATCHED THEN INSERT *
            """
        )
    except Exception as e:
        logger.exception("Failed to merge batch %s: %s", batch_id, str(e))
        raise 
    finally:
        if view_created:
            session.catalog.dropTempView(view)
        out.unpersist()

def write_rejected(rejected_df, batch_id: int) -> None:
    """Idempotent write to the dead-letter table (dedupe on Kafka coordinates)."""
    if rejected_df.isEmpty():
        logger.info("Nothing to be rejected is batch %s",batch_id)
        return
    
    else:
        try:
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


            session = out.sparkSession  # the batch's cloned session, where the view lives
            view = f"rejected_batch_{batch_id}"
            out.createOrReplaceTempView(view)
            try:
                session.sql(
                    f"""
                    MERGE INTO {REJECTED_TABLE} AS t
                    USING {view} AS s
                    ON  t.kafka_topic     = s.kafka_topic
                    AND t.kafka_partition = s.kafka_partition
                    AND t.kafka_offset    = s.kafka_offset
                    AND t.rejected_ts >= s.rejected_ts - INTERVAL 2 DAYS
                    WHEN NOT MATCHED THEN INSERT *
                    """
                )
            finally:
                session.catalog.dropTempView(view)
        except Exception:
            logger.exception(
                "Merging rejected data has failed on batch %s",
                batch_id,
            )
            raise

def ingest_batch(batch_df, batch_id: int) -> None:
    batch_df = batch_df.persist()  # one Kafka read instead of several
    session = batch_df.sparkSession
    try:
        if batch_df.isEmpty():
            logger.info("Batch %s is empty, skipping", batch_id)
            return

        write_bronze(batch_df, batch_id)

        now_epoch = int(time.time()) # NOTE: time of rejection for further analysis if system went haywire

        classified = add_reject_reason_native(
            batch_df,
            now_epoch=now_epoch,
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
        classified = classified.withColumn(
            "_duplicate_rn", F.row_number().over(duplicate_window)
        ).withColumn(
            "reject_reason",
            F.when(
                F.col("reject_reason").isNull() & (F.col("_duplicate_rn") > 1),
                "duplicate_event_id",
            ).otherwise(F.col("reject_reason")),
        )
        write_rejected(classified.filter(F.col("reject_reason").isNotNull()), batch_id)
        valid = classified.filter("reject_reason IS NULL").filter(F.col("event_id").isNotNull())

        incoming = valid.select(*TARGET_COLUMNS)

        # Min/max bounds on event_ts so the MERGE only touches nearby partitions
        tol = MERGE_TOLERANCE_DAYS
        ###################################################################################
        ### Here I use a rolling window of 3 Days for any late arriving data and merging, keep in mind that it's already
        ### deduplicated above, so that's a 1 day ahead (mistyped) or 1 day behind (very late arriving)
        ###################################################################################
        bounds_row = (
            incoming.agg(
                (F.date_trunc("day", F.min("event_ts")) - F.expr(f"INTERVAL {tol} DAYS")).alias("lo"),
                (F.date_trunc("day", F.max("event_ts")) + F.expr(f"INTERVAL {tol + 1} DAYS")).alias("hi"),
            )
            .first()
        )
        
        if bounds_row is None or bounds_row["lo"] is None or bounds_row["hi"] is None:
            logger.info("Batch %s: no valid rows after filtering", batch_id)
            return
        
        lo_val = bounds_row["lo"]
        hi_val = bounds_row["hi"]
        
        view = f"incoming_events_batch_{batch_id}"
        incoming.createOrReplaceTempView(view)
        try:
            session.sql(
                f"""
                MERGE INTO {FULL_TABLE_NAME} AS target
                USING {view} AS source
                ON  target.event_id = source.event_id
                AND target.event_ts >= ?
                AND target.event_ts <  ?
                WHEN MATCHED AND source.event_ts >= target.event_ts THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """,
                [F.lit(lo_val), F.lit(hi_val)],
            ) # Positional arguments are supported in spark 3.5.x so i can use it here :)
        finally:
            session.catalog.dropTempView(view)
    finally:
        batch_df.unpersist()


# --------------------------------------------------------------------------- #
# Maintenance (runs inside foreachBatch so it never overlaps a MERGE commit)
# --------------------------------------------------------------------------- #


def process_batch(batch_df, batch_id: int) -> None:
    ingest_batch(batch_df, batch_id)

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
