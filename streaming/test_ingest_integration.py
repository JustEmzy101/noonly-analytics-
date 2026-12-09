"""Integration proof for the Kafka -> Iceberg ingest path.

This drives the *real* ``parse_payload`` -> ``ingest_batch`` code against a
throwaway ``integration_test`` namespace on the live Nessie + MinIO stack. It
proves the properties the unit tests cannot:

  * replaying a batch leaves bronze/silver/DLQ row counts stable
  * a late correction UPDATEs silver instead of INSERTing a duplicate
  * a NULL kafka_timestamp lands exactly once in the rejected table, never in
    bronze, even when the batch is replayed
  * epoch-millis event_ts is accepted

Everything writes to ``nessie.integration_test.*`` so the streaming job's
``streaming.*`` tables are never touched.

Run from the compose network (Spark 3.5.9 / Java 17; catalog config comes from
``/opt/spark/conf/spark-defaults.conf``; Nessie + MinIO must be up):

    docker compose exec spark-kafka-to-iceberg \
      /opt/spark/bin/spark-submit --master "local[1]" \
      /opt/spark/bin/tests/test_ingest_integration.py
"""
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

# --------------------------------------------------------------------------- #
# Configure the pipeline BEFORE importing it: kafka_to_iceberg reads env and
# builds table names at import time. These overrides win over the container env.
# --------------------------------------------------------------------------- #
os.environ["ICEBERG_CATALOG"] = "nessie"
os.environ["ICEBERG_NAMESPACE"] = "integration_test"
os.environ["ICEBERG_TABLE"] = "events_it"
os.environ["ICEBERG_RAW_TABLE"] = "events_raw_it"
os.environ["NESSIE_REF"] = "main"
os.environ["S3_BUCKET"] = "warehouse"
os.environ["S3_ENDPOINT"] = "http://minio:9000"
# 30 days so a correction arriving two days late still falls inside the merge
# lookback (compose defaults are 1 day, which would not exercise the fix).
os.environ["EVENT_TS_MAX_AGE_DAYS"] = "30"
os.environ["SILVER_MERGE_LOOKBACK_DAYS"] = "30"

try:
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    HAVE_PYSPARK = True
except ImportError:  # pragma: no cover
    HAVE_PYSPARK = False

if HAVE_PYSPARK:
    import kafka_to_iceberg as k2i
    from validate_payload import parse_payload

    RAW_SCHEMA = T.StructType(
        [
            T.StructField("topic", T.StringType()),
            T.StructField("partition", T.IntegerType()),
            T.StructField("offset", T.LongType()),
            T.StructField("value", T.BinaryType()),
            T.StructField("key", T.BinaryType()),
            T.StructField("timestamp", T.TimestampType()),
        ]
    )


NOW = datetime(2026, 10, 27, 12, 0, tzinfo=timezone.utc)


def make_event(event_id, event_ts, quantity=2, unit_price=100.0, **overrides):
    """Build a minimal, valid v1 purchase event."""
    event = {
        "schema_version": 1,
        "event_id": event_id,
        "producer_id": "integration-producer",
        "sequence_number": 1,
        "event_type": "purchase",
        "customer_id": 4321,
        "product_id": 88,
        "product_category": "electronics",
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(quantity * unit_price, 2),
        "event_ts": event_ts.isoformat(),
    }
    event.update(overrides)
    return event


def parsed_batch(spark, records):
    """Turn record dicts into the exact shape ingest_batch() expects.

    record = {"offset": int, "value": dict, "key": str|None, "ts": datetime|None}
    """
    rows = [
        (
            "events",
            0,
            rec["offset"],
            json.dumps(rec["value"]).encode("utf-8"),
            None if rec.get("key") is None else str(rec["key"]).encode("utf-8"),
            rec.get("ts"),
        )
        for rec in records
    ]
    raw = spark.createDataFrame(rows, RAW_SCHEMA)
    return parse_payload(raw).withColumn("ingest_ts", F.current_timestamp())


@unittest.skipUnless(HAVE_PYSPARK, "pyspark is required for the integration test")
class IngestIntegrationTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = k2i.build_spark()
        cls.spark.sparkContext.setLogLevel("WARN")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    # ------------------------------------------------------------------ #
    # Helpers
    # ------------------------------------------------------------------ #
    def setUp(self):
        self._reset_tables()

    def _reset_tables(self):
        s = self.spark
        s.sql(
            "CREATE NAMESPACE IF NOT EXISTS "
            f"{k2i.ICEBERG_CATALOG}.{k2i.ICEBERG_NAMESPACE}"
        )
        for table in (k2i.REJECTED_TABLE, k2i.FULL_RAW_TABLE, k2i.FULL_TABLE_NAME):
            s.sql(f"DROP TABLE IF EXISTS {table}")
        k2i.ensure_target_table(s)

    def _count(self, table):
        return self.spark.table(table).count()

    def _rows(self, table, **filters):
        df = self.spark.table(table)
        for column, value in filters.items():
            df = df.filter(F.col(column) == value)
        return df.collect()

    # ------------------------------------------------------------------ #
    # Tests
    # ------------------------------------------------------------------ #
    def test_replaying_a_batch_is_idempotent(self):
        record = {
            "offset": 1,
            "value": make_event("evt-replay", NOW),
            "key": "4321",
            "ts": NOW,
        }

        k2i.ingest_batch(parsed_batch(self.spark, [record]), batch_id=1)
        self.assertEqual(1, self._count(k2i.FULL_TABLE_NAME))
        self.assertEqual(1, self._count(k2i.FULL_RAW_TABLE))
        self.assertEqual(0, self._count(k2i.REJECTED_TABLE))

        # Replay the same Kafka coordinates (at-least-once delivery).
        k2i.ingest_batch(parsed_batch(self.spark, [record]), batch_id=1)
        self.assertEqual(1, self._count(k2i.FULL_TABLE_NAME), "silver duplicated")
        self.assertEqual(1, self._count(k2i.FULL_RAW_TABLE), "bronze duplicated")
        self.assertEqual(0, self._count(k2i.REJECTED_TABLE), "DLQ polluted")

    def test_late_correction_updates_instead_of_inserting(self):
        original = {
            "offset": 10,
            "value": make_event("evt-late", NOW, quantity=2, unit_price=100.0),
            "key": "4321",
            "ts": NOW,
        }
        k2i.ingest_batch(parsed_batch(self.spark, [original]), batch_id=10)

        # Correction is newer (event_ts +1h) but arrives two days late.
        correction_ts = NOW + timedelta(hours=1)
        correction = {
            "offset": 11,
            "value": make_event(
                "evt-late",
                correction_ts,
                quantity=3,
                unit_price=100.0,
                sequence_number=2,
            ),
            "key": "4321",
            "ts": NOW + timedelta(days=2),
        }
        k2i.ingest_batch(parsed_batch(self.spark, [correction]), batch_id=11)

        rows = self._rows(k2i.FULL_TABLE_NAME, event_id="evt-late")
        self.assertEqual(1, len(rows), "late correction inserted a duplicate")
        self.assertEqual(3, rows[0]["quantity"])
        self.assertAlmostEqual(300.0, rows[0]["total_amount"], places=2)
        self.assertEqual(
            correction_ts.replace(tzinfo=None),
            rows[0]["event_ts"],
            "silver did not adopt the newer event_ts",
        )
        # Bronze is the audit log: both raw Kafka records must survive.
        bronze = self.spark.table(k2i.FULL_RAW_TABLE).filter(
            F.col("kafka_offset").isin(10, 11)
        )
        self.assertEqual(2, bronze.count())

    def test_null_kafka_timestamp_is_rejected_once(self):
        record = {
            "offset": 50,
            "value": make_event("evt-nullts", datetime.now(timezone.utc)),
            "key": "4321",
            "ts": None,
        }

        k2i.ingest_batch(parsed_batch(self.spark, [record]), batch_id=20)
        rejected = self._rows(k2i.REJECTED_TABLE, kafka_offset=50)
        self.assertEqual(1, len(rejected))
        self.assertEqual("missing_kafka_timestamp", rejected[0]["reject_reason"])
        self.assertEqual(
            0,
            self.spark.table(k2i.FULL_RAW_TABLE)
            .filter(F.col("kafka_offset") == 50)
            .count(),
            "a NULL-timestamp record leaked into bronze",
        )

        # Replay must not duplicate the dead-letter row.
        k2i.ingest_batch(parsed_batch(self.spark, [record]), batch_id=20)
        rejected = self._rows(k2i.REJECTED_TABLE, kafka_offset=50)
        self.assertEqual(1, len(rejected), "DLQ duplicated on replay")

    def test_epoch_millis_event_ts_is_accepted(self):
        now = datetime.now(timezone.utc)
        event = make_event("evt-epoch", now)
        event["event_ts"] = str(int(now.timestamp() * 1000))
        record = {"offset": 70, "value": event, "key": "4321", "ts": now}

        k2i.ingest_batch(parsed_batch(self.spark, [record]), batch_id=30)

        rows = self._rows(k2i.FULL_TABLE_NAME, event_id="evt-epoch")
        self.assertEqual(1, len(rows), "epoch-millis event was not accepted")
        self.assertIsNotNone(rows[0]["event_ts"])
        self.assertEqual(
            0,
            self.spark.table(k2i.REJECTED_TABLE)
            .filter(F.col("kafka_offset") == 70)
            .count(),
        )


if __name__ == "__main__":
    # Ignore spark-submit's extra args; force verbose.
    unittest.main(verbosity=2, argv=[sys.argv[0]])
