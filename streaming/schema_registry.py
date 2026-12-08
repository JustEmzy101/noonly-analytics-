"""Single source of truth for the events schema.

All schema-derived artifacts (StructType, DDL, column lists, validation rules)
are generated from the FIELD_REGISTRY below.
"""
from dataclasses import dataclass
from pyspark.sql import types as T
from payload_validation import (
    ALLOWED_CHANNELS,
    ALLOWED_CURRENCIES,
    ALLOWED_CUSTOMER_SEGMENTS,
    ALLOWED_DEVICE_TYPES,
    ALLOWED_EVENT_TYPES,
    ALLOWED_PAYMENT_METHODS,
    ALLOWED_PRODUCT_CATEGORIES,
)

# --------------------------------------------------------------------------- #
# Canonical field definitions
# --------------------------------------------------------------------------- #
@dataclass(frozen=True, slots=True)
class Field:
    name: str
    spark_type: T.DataType
    sql_type: str                  # Iceberg/SQL DDL type
    nullable: bool = True
    is_v2: bool = False            # Only present when schema_version == 2
    validation: str | None = None  # Validation rule key (see VALIDATORS)


FIELD_REGISTRY = [
    # ---- Base fields (v1 + v2) ----
    Field("event_id", T.StringType(), "STRING", nullable=False),
    Field("producer_id", T.StringType(), "STRING", nullable=False),
    Field("sequence_number", T.IntegerType(), "INT", nullable=False,
          validation="positive"),
    Field("event_type", T.StringType(), "STRING", nullable=False,
          validation="enum:event_type"),
    Field("customer_id", T.IntegerType(), "INT", nullable=False,
          validation="positive"),
    Field("product_id", T.IntegerType(), "INT", nullable=False,
          validation="positive"),
    Field("product_category", T.StringType(), "STRING", nullable=False,
          validation="enum:product_category"),
    Field("quantity", T.IntegerType(), "INT", nullable=False,
          validation="positive_integer"),
    Field("unit_price", T.DoubleType(), "DOUBLE", nullable=False,
          validation="positive_finite"),
    Field("total_amount", T.DoubleType(), "DOUBLE", nullable=False,
          validation="positive_finite"),
    Field("event_ts", T.StringType(), "TIMESTAMP", nullable=False),
    # ---- V2-only fields ----
    Field("schema_version", T.IntegerType(), "INT", nullable=False,
          is_v2=True, validation="enum:schema_version"),
    Field("session_id", T.StringType(), "STRING", is_v2=True),
    Field("order_id", T.StringType(), "STRING", is_v2=True),
    Field("customer_segment", T.StringType(), "STRING", is_v2=True,
          validation="enum:customer_segment"),
    Field("country", T.StringType(), "STRING", is_v2=True),
    Field("region", T.StringType(), "STRING", is_v2=True),
    Field("product_brand", T.StringType(), "STRING", is_v2=True),
    Field("discount_amount", T.DoubleType(), "DOUBLE", is_v2=True,
          validation="non_negative_finite"),
    Field("tax_amount", T.DoubleType(), "DOUBLE", is_v2=True,
          validation="non_negative_finite"),
    Field("shipping_amount", T.DoubleType(), "DOUBLE", is_v2=True,
          validation="non_negative_finite"),
    Field("currency", T.StringType(), "STRING", is_v2=True,
          validation="enum:currency"),
    Field("channel", T.StringType(), "STRING", is_v2=True,
          validation="enum:channel"),
    Field("device_type", T.StringType(), "STRING", is_v2=True,
          validation="enum:device_type"),
    Field("campaign_id", T.StringType(), "STRING", is_v2=True),
    Field("promo_code", T.StringType(), "STRING", is_v2=True),
    Field("payment_method", T.StringType(), "STRING", is_v2=True,
          validation="enum:payment_method"),
    Field("payment_status", T.StringType(), "STRING", is_v2=True),
    Field("original_order_id", T.StringType(), "STRING", is_v2=True),
    Field("refund_amount", T.DoubleType(), "DOUBLE", is_v2=True,
          validation="positive_finite"),
    Field("return_reason", T.StringType(), "STRING", is_v2=True),
]

# Metadata fields (added during ingest, not in Kafka payload)
METADATA_FIELDS = [
    Field("kafka_key", T.StringType(), "STRING"),
    Field("kafka_topic", T.StringType(), "STRING"),
    Field("kafka_partition", T.IntegerType(), "INT"),
    Field("kafka_offset", T.LongType(), "BIGINT"),
    Field("kafka_timestamp", T.TimestampType(), "TIMESTAMP"),
    Field("ingest_ts", T.TimestampType(), "TIMESTAMP"),
    Field("raw_payload", T.StringType(), "STRING"),
]

ALL_FIELDS = FIELD_REGISTRY + METADATA_FIELDS


# --------------------------------------------------------------------------- #
# Validation rule -> allowed-values mapping (used by add_reject_reason_native)
# --------------------------------------------------------------------------- #
VALIDATION_ENUMS = {
    "event_type": ALLOWED_EVENT_TYPES,
    "product_category": ALLOWED_PRODUCT_CATEGORIES,
    "schema_version": (1, 2),
    "customer_segment": ALLOWED_CUSTOMER_SEGMENTS,
    "currency": ALLOWED_CURRENCIES,
    "channel": ALLOWED_CHANNELS,
    "device_type": ALLOWED_DEVICE_TYPES,
    "payment_method": ALLOWED_PAYMENT_METHODS,
}


# --------------------------------------------------------------------------- #
# Generated artifacts (import these instead of duplicating)
# --------------------------------------------------------------------------- #
def get_event_schema() -> T.StructType:
    """Spark StructType for from_json(payload, schema)."""
    return T.StructType([
        T.StructField(f.name, f.spark_type, f.nullable)
        for f in FIELD_REGISTRY
    ])


def get_target_columns() -> list[str]:
    """Column order for the silver table (payload + metadata)."""
    return [f.name for f in ALL_FIELDS]


def get_v2_column_ddl() -> list[tuple[str, str]]:
    """(name, sql_type) for ALTER TABLE ADD COLUMNS (v2 fields only)."""
    return [(f.name, f.sql_type) for f in FIELD_REGISTRY if f.is_v2]


def get_stream_selects(exclude: set[str] | None = None) -> list:
    """List of F.col("payload.x").alias("x") for build_stream().select().

    Args:
        exclude: Field names to skip (e.g., {"event_ts"} which is handled separately).
    """
    from pyspark.sql import functions as F
    exclude = exclude or set()
    return [
        F.col(f"payload.{f.name}").alias(f.name)
        for f in FIELD_REGISTRY
        if f.name not in exclude
    ]


def get_create_table_ddl(table_name: str, partition_col: str = "event_ts") -> str:
    """Render CREATE TABLE DDL for the silver table."""
    cols = ",\n            ".join(f"{f.name} {f.sql_type}" for f in ALL_FIELDS)
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            {cols}
        )
        USING iceberg
        PARTITIONED BY (days({partition_col}))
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


def get_raw_table_ddl(table_name: str) -> str:
    """Render CREATE TABLE DDL for the bronze raw table."""
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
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


def get_rejected_table_ddl(table_name: str) -> str:
    """Render CREATE TABLE DDL for the rejected/DLQ table."""
    return f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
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


def get_merge_insert_clauses() -> tuple[str, str]:
    """Return (insert_columns, insert_values) for the MERGE statement."""
    cols = ",\n            ".join(f.name for f in ALL_FIELDS)
    vals = ",\n            ".join(f"source.{f.name}" for f in ALL_FIELDS)
    return cols, vals
