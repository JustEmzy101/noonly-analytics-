import logging
import os
import socket
import sys
import time
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T
from payload_validation import classify_payload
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
    spark.sparkContext.addPyFile(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "payload_validation.py")
    )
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
        .withColumn("payload", F.from_json(F.col("raw_payload"), EVENT_SCHEMA))
        .select(
            "kafka_topic",
            "kafka_key",
            "raw_value",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "raw_payload",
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

def _build_payload_classifier(max_future_minutes: int, max_age_days: int):
    def _classify(raw_value, kafka_key, now_epoch):
        try:
            return classify_payload(
                raw_value,
                kafka_key,
                int(now_epoch),
                max_future_minutes,
                max_age_days,
            )
        except Exception:
            return "validation_error"

    return F.udf(_classify, T.StringType())


classify_payload_udf = _build_payload_classifier(
    EVENT_TS_MAX_FUTURE_MINUTES, EVENT_TS_MAX_AGE_DAYS
)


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
        
        #TODO: Replace the UDF with spark-native methods or switch it to JAVA avoidiong Py4J performance hit

        classified = batch_df.withColumn(
            "reject_reason",
            F.coalesce(
                classify_payload_udf(
                    F.col("raw_value"),
                    F.col("kafka_key"),
                    F.lit(now_epoch),
                ),
                F.when(F.col("event_ts").isNull(), "unparseable_event_ts"),
            ),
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
def ts_ago_minutes(minutes: int) -> str:
    return spark.sql(
        f"SELECT date_format(current_timestamp() - INTERVAL {minutes} MINUTES, 'yyyy-MM-dd HH:mm:ss')"
    ).first()[0]


_last_orphan_cleanup: float | None = None # TODO: Change that architecture as this variable is not thread-safe and can altered by other threads

# FIX:: that's a whole shenanigan must go away as it runs completly rolling

def run_maintenance(batch_id: int) -> None:
    global _last_orphan_cleanup

    cat = ICEBERG_CATALOG
    if COMPACT_EVERY > 0 and batch_id > 0 and batch_id % COMPACT_EVERY == 0:
        for table_name, rewrite_position_deletes in MAINTENANCE_TABLES:
            logger.info(
                "Maintenance: compacting data files in %s (batch %s)",
                table_name,
                batch_id,
            )
            try:
                spark.sql(
                    f"""
                    CALL {cat}.system.rewrite_data_files(
                        table => '{table_name}',
                        options => map('min-input-files', '10', 'delete-file-threshold', '5')
                    )
                    """
                )
                if rewrite_position_deletes:
                    spark.sql(
                        f"CALL {cat}.system.rewrite_position_delete_files(table => '{table_name}')"
                    )
                logger.info(
                    "Maintenance: compaction complete for %s (batch %s)",
                    table_name,
                    batch_id,
                )
            except Exception:
                logger.exception(
                    "Compaction failed for %s at batch %s; continuing stream",
                    table_name,
                    batch_id,
                )

        for table_name, _ in MAINTENANCE_TABLES:
            logger.info(
                "Maintenance: expiring snapshots older than %s minutes in %s (batch %s)",
                SNAPSHOT_EXPIRE_MINUTES,
                table_name,
                batch_id,
            )
            try:
                spark.sql(
                    f"""
                    CALL {cat}.system.expire_snapshots(
                        table => '{table_name}',
                        older_than => TIMESTAMP '{ts_ago_minutes(SNAPSHOT_EXPIRE_MINUTES)}',
                        retain_last => {SNAPSHOT_RETAIN_LAST}
                    )
                    """
                )
                logger.info(
                    "Maintenance: snapshot expiry complete for %s (batch %s)",
                    table_name,
                    batch_id,
                )
            except Exception:
                logger.exception(
                    "Snapshot expiry failed for %s at batch %s; continuing stream",
                    table_name,
                    batch_id,
                )

    now = time.monotonic()
    if _last_orphan_cleanup is None:
        _last_orphan_cleanup = now
    elif now - _last_orphan_cleanup >= ORPHAN_CLEANUP_INTERVAL_SECONDS:
        # Advance the timer before the attempt so failures do not retry on
        # every micro-batch.
        _last_orphan_cleanup = now
        for table_name, _ in MAINTENANCE_TABLES:
            logger.info(
                "Maintenance: removing orphan files older than %s minutes in %s (batch %s)",
                ORPHAN_OLDER_THAN_MINUTES,
                table_name,
                batch_id,
            )
            try:
                spark.sql(
                    f"""
                    CALL {cat}.system.remove_orphan_files(
                        table => '{table_name}',
                        older_than => TIMESTAMP '{ts_ago_minutes(ORPHAN_OLDER_THAN_MINUTES)}'
                    )
                    """
                )
                logger.info(
                    "Maintenance: orphan cleanup complete for %s (batch %s)",
                    table_name,
                    batch_id,
                )
            except Exception:
                logger.exception(
                    "Orphan cleanup failed for %s at batch %s; continuing stream",
                    table_name,
                    batch_id,
                )


def process_batch(batch_df, batch_id: int) -> None:
    ingest_batch(batch_df, batch_id)
   # run_maintenance(batch_id)  # runs even when the batch was empty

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
