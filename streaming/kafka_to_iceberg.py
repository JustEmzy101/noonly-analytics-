import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from kafka import KafkaAdminClient
from kafka.errors import KafkaError, NoBrokersAvailable

# Schema registry - single source of truth
from schema_registry import (
    ALL_FIELDS,
    get_target_columns,
    get_all_column_ddl,
    get_create_table_ddl,
    get_raw_table_ddl,
    get_rejected_table_ddl,
    get_merge_insert_clauses,
)
from validate_payload import (
    add_duplicate_rejections,
    add_reject_reason_native,
    parse_payload,
)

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
NESSIE_URI = os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")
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
    os.getenv("SILVER_MERGE_LOOKBACK_DAYS", str(EVENT_TS_MAX_AGE_DAYS))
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

# Generated from schema registry - single source of truth
TARGET_COLUMNS = get_target_columns()
ALL_COLUMN_DDL = get_all_column_ddl()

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


# Template defaults: these mirror config/spark/spark-defaults.conf so the
# module can bootstrap its own Iceberg/Nessie catalog config without relying
# on an external Spark defaults file.
def build_spark() -> SparkSession:
    prefix = f"spark.sql.catalog.{ICEBERG_CATALOG}"

    spark = (
        SparkSession.builder.appName(APP_NAME)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", OUTPUT_SHUFFLE_PARTITIONS)
        .config(prefix, "org.apache.iceberg.spark.SparkCatalog")
        .config(
            f"{prefix}.catalog-impl",
            "org.apache.iceberg.nessie.NessieCatalog",
        )
        .config(f"{prefix}.uri", NESSIE_URI)
        .config(f"{prefix}.ref", NESSIE_REF)
        .config(f"{prefix}.warehouse", f"s3://{S3_BUCKET}/")
        .config(f"{prefix}.s3.endpoint", S3_ENDPOINT)
        .config(f"{prefix}.s3.path-style-access", "true")
        .config(f"{prefix}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        )
        .config("spark.sql.defaultCatalog", ICEBERG_CATALOG)
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.join.preferSortMergeJoin", "false")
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

    parsed_stream = parse_payload(raw_stream).withColumn(
        "ingest_ts", F.current_timestamp()
    )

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
    spark.sql(get_create_table_ddl(FULL_TABLE_NAME))
    ensure_table_columns(spark, FULL_TABLE_NAME, ALL_COLUMN_DDL)
    spark.sql(get_raw_table_ddl(FULL_RAW_TABLE))
    spark.sql(get_rejected_table_ddl(REJECTED_TABLE))
    ensure_table_columns(
        spark,
        REJECTED_TABLE,
        [
            ("raw_value", "BINARY"),
            ("raw_payload_base64", "STRING"),
        ],
    )


# --------------------------------------------------------------------------- #
# Batch processing
# --------------------------------------------------------------------------- #
def write_bronze(batch_df, batch_id: int) -> None:
    """Write Kafka records with a broker timestamp to the raw audit table.

    Records with a NULL kafka_timestamp are skipped here; the validation stage
    flags them as "missing_kafka_timestamp" and the rejected-table MERGE routes
    them idempotently. Duplicates on Kafka coordinates are collapsed within the
    batch, and the MERGE keeps replayed batches idempotent on
    (topic, partition, offset).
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

    # Records without a broker timestamp cannot be written to bronze here.
    # add_reject_reason_native() already flags them as "missing_kafka_timestamp",
    # so they flow through ingest_batch -> write_rejected, whose MERGE is
    # idempotent on Kafka coordinates. Do NOT write them directly from here:
    # a replayed batch would append them twice, resurrecting the DLQ
    # duplication bug this pipeline is supposed to avoid.
    skipped = stats["n"] - stats["ts_count"]
    if skipped:
        logger.warning(
            "Batch %s: %s record(s) have a NULL kafka_timestamp; "
            "deferring them to the rejected-table path",
            batch_id,
            skipped,
        )

    bronze_df = batch_df.filter(F.col("kafka_timestamp").isNotNull())
    if stats["ts_count"] == 0:
        logger.info(
            "Batch %s: no records with a valid kafka_timestamp for bronze",
            batch_id,
        )
        return None

    lower = stats["min_ts"].replace(hour=0, minute=0, second=0, microsecond=0)
    upper = (
        stats["max_ts"].replace(hour=0, minute=0, second=0, microsecond=0)
        + timedelta(days=1)
    )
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

    Duplicates on Kafka coordinates (topic, partition, offset) are collapsed
    within the batch and across replays using MERGE. The first occurrence
    (by rejected_ts) is kept.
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
        "raw_value",
        "raw_payload",
        F.base64(F.col("raw_value")).alias("raw_payload_base64"),
        F.current_timestamp().alias("rejected_ts"),
        F.lit(batch_id).cast("bigint").alias("batch_id"),
    )

    try:
        out.createOrReplaceTempView(view)
        # Cross-replay dedupe is handled by MERGE on Kafka coordinates.
        session.sql(
            f"""
            MERGE INTO {REJECTED_TABLE} AS target
            USING (
                SELECT *
                FROM (
                    SELECT *,
                        ROW_NUMBER() OVER (
                            PARTITION BY kafka_topic, kafka_partition, kafka_offset
                            ORDER BY rejected_ts ASC
                        ) AS rn
                    FROM {view}
                ) AS deduped
                WHERE deduped.rn = 1
            ) AS source
            ON  target.kafka_topic     = source.kafka_topic
            AND target.kafka_partition = source.kafka_partition
            AND target.kafka_offset    = source.kafka_offset
            WHEN NOT MATCHED THEN
                INSERT (reject_reason, kafka_topic, kafka_key, kafka_partition, kafka_offset,
                        kafka_timestamp, raw_value, raw_payload, raw_payload_base64,
                        rejected_ts, batch_id)
                VALUES (source.reject_reason, source.kafka_topic, source.kafka_key,
                        source.kafka_partition, source.kafka_offset, source.kafka_timestamp,
                        source.raw_value, source.raw_payload, source.raw_payload_base64,
                        source.rejected_ts, source.batch_id)
            """
        )
    except Exception:
        logger.exception(
            "Merging rejected data failed on batch %s",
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

        classified = add_duplicate_rejections(
            add_reject_reason_native(
                batch_df,
                fallback_now_epoch=fallback_now_epoch,
                max_future_minutes=EVENT_TS_MAX_FUTURE_MINUTES,
                max_age_days=EVENT_TS_MAX_AGE_DAYS,
            )
        ).persist()

        write_rejected(
            classified.filter(F.col("reject_reason").isNotNull()),
            batch_id,
        )
        valid = classified.filter("reject_reason IS NULL")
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

        # Span the merge window from the earliest event in the batch through
        # the freshest, keeping the late-correction lookback tail. The window
        # must cover the whole batch so no valid row falls outside the ON
        # predicate and gets re-inserted with a duplicate event_id.
        lookback_start = max_ts - timedelta(days=SILVER_MERGE_LOOKBACK_DAYS)
        batch_min_ts = stats["min_ts"]
        # min() covers both the full batch span and the lookback tail;
        # guard against a null min_ts.
        window_start = (
            lookback_start
            if batch_min_ts is None
            else min(batch_min_ts, lookback_start)
        )
        window_end = max_ts + timedelta(
            minutes=SILVER_MERGE_FUTURE_TOLERANCE_MINUTES
        )

        insert_columns, insert_values = get_merge_insert_clauses()

        # Build UPDATE SET clause from ALL_FIELDS (payload + metadata)
        update_clauses = ",\n                    ".join(
            f"target.{f.name} = source.{f.name}" for f in ALL_FIELDS
        )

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
                    {update_clauses}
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

    if SILVER_MERGE_LOOKBACK_DAYS < EVENT_TS_MAX_AGE_DAYS:
        raise ValueError(
            f"SILVER_MERGE_LOOKBACK_DAYS ({SILVER_MERGE_LOOKBACK_DAYS:g}) must be "
            f">= EVENT_TS_MAX_AGE_DAYS ({EVENT_TS_MAX_AGE_DAYS:g}); otherwise "
            "late-arriving corrections older than the merge lookback will insert "
            "duplicate event_ids. Raise the lookback or lower the age limit."
        )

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
