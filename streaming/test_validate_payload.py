"""Tests for the Spark-native event pipeline.

Covers parsing, validation, duplicate handling, and the schema-registry DDL
that the stream creates. These tests replace the former pure-Python
``classify_payload`` suite; the Spark validator is now the only implementation.
"""
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    HAVE_PYSPARK = True
except ImportError:  # pragma: no cover - exercised outside the Spark image
    HAVE_PYSPARK = False

if HAVE_PYSPARK:
    from schema_registry import (
        ALL_FIELDS,
        get_create_table_ddl,
        get_event_schema,
        get_rejected_table_ddl,
        get_target_columns,
    )
    from validate_payload import (
        add_duplicate_rejections,
        add_reject_reason_native,
        parse_payload,
    )


NOW = int(datetime(2026, 10, 27, 12, 0, tzinfo=timezone.utc).timestamp())
NOW_DT = datetime.fromtimestamp(NOW, tz=timezone.utc)


def valid_event() -> dict:
    quantity = 2
    unit_price = 149.99
    return {
        "schema_version": 1,
        "event_id": "7b8f1f3d-6174-4af0-b1a3-9d30ce3a9f77",
        "producer_id": "python-producer",
        "sequence_number": 1,
        "event_type": "purchase",
        "customer_id": 4321,
        "product_id": 88,
        "product_category": "electronics",
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": round(quantity * unit_price, 2),
        "event_ts": NOW_DT.isoformat(),
    }


def valid_event_v2(event_type: str = "purchase") -> dict:
    quantity = 2
    unit_price = 149.99
    discount = 10.0
    tax = 24.0
    shipping = 5.0
    is_refund = event_type == "refund"
    total = round(quantity * unit_price - discount + tax + shipping, 2)
    return {
        "schema_version": 2,
        "event_id": "7b8f1f3d-6174-4af0-b1a3-9d30ce3a9f77",
        "producer_id": "python-producer",
        "sequence_number": 1,
        "event_type": event_type,
        "event_ts": NOW_DT.isoformat(),
        "session_id": "sess-123",
        "order_id": "ord-456",
        "customer_id": 4321,
        "customer_segment": "gold",
        "country": "US",
        "region": "west",
        "product_id": 88,
        "product_category": "electronics",
        "product_brand": "Acme",
        "quantity": quantity,
        "unit_price": unit_price,
        "discount_amount": discount,
        "tax_amount": tax,
        "shipping_amount": shipping,
        "total_amount": total,
        "currency": "USD",
        "channel": "web",
        "device_type": "desktop",
        "campaign_id": "cmp-001",
        "promo_code": "PROMO01",
        "payment_method": "card",
        "payment_status": "refunded" if is_refund else "captured",
        "original_order_id": "ord-456" if is_refund else "",
        "refund_amount": total if is_refund else 0.0,
        "return_reason": "damaged" if is_refund else "",
    }


def encode(event: dict) -> bytes:
    return json.dumps(event).encode("utf-8")


def with_raw_token(event: dict, field: str, token: str) -> bytes:
    """Encode ``event`` with ``field`` replaced by a raw JSON token.

    Used to exercise numbers that Python's ``json`` module cannot represent
    (for example ``1e400``, which Spark parses as Infinity).
    """
    payload = json.dumps(event)
    old = f'"{field}": {json.dumps(event[field])}'
    if old not in payload:
        raise AssertionError(f"could not replace {field} in payload")
    return payload.replace(old, f'"{field}": {token}', 1).encode("utf-8")


@unittest.skipUnless(HAVE_PYSPARK, "pyspark is required for pipeline tests")
class ValidatePayloadTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.warehouse = tempfile.mkdtemp(prefix="spark-validation-warehouse-")
        cls.spark = (
            SparkSession.builder.master("local[1]")
            .appName("test-validate-payload")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.warehouse.dir", cls.warehouse)
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    # ------------------------------------------------------------------ #
    # Fixtures
    # ------------------------------------------------------------------ #
    def _frame(self, raw, key="4321", ts=NOW_DT):
        key_bytes = None if key is None else key.encode("utf-8")
        row = ("events", 0, 0, raw, key_bytes, ts)
        schema = T.StructType(
            [
                T.StructField("topic", T.StringType()),
                T.StructField("partition", T.IntegerType()),
                T.StructField("offset", T.LongType()),
                T.StructField("value", T.BinaryType()),
                T.StructField("key", T.BinaryType()),
                T.StructField("timestamp", T.TimestampType()),
            ]
        )
        return self.spark.createDataFrame([row], schema)

    def _parse(self, raw, key="4321", ts=NOW_DT):
        return parse_payload(self._frame(raw, key=key, ts=ts))

    def _reason(self, raw, key="4321", ts=NOW_DT):
        parsed = self._parse(raw, key=key, ts=ts)
        result = add_reject_reason_native(parsed, fallback_now_epoch=NOW)
        return result.select("reject_reason").first()[0]

    def assert_reason(self, raw, expected, key="4321", ts=NOW_DT):
        self.assertEqual(expected, self._reason(raw, key=key, ts=ts))

    def with_change(self, **changes):
        event = valid_event()
        event.update(changes)
        return event

    def without(self, field):
        event = valid_event()
        event.pop(field)
        return event

    # ------------------------------------------------------------------ #
    # Parsing
    # ------------------------------------------------------------------ #
    def test_valid_v1_event(self):
        self.assert_reason(encode(valid_event()), None)

    def test_valid_v2_event_and_refund(self):
        self.assert_reason(encode(valid_event_v2()), None)
        self.assert_reason(encode(valid_event_v2("refund")), None)

    def test_parse_payload_shape(self):
        parsed = self._parse(encode(valid_event()))
        schema = parsed.schema
        self.assertIsInstance(schema["event_ts"].dataType, T.TimestampType)
        self.assertIsInstance(schema["event_ts_raw"].dataType, T.StringType)
        self.assertIsInstance(schema["raw_value"].dataType, T.BinaryType)
        self.assertIsInstance(schema["payload"].dataType, T.StructType)
        self.assertIsInstance(schema["raw_payload"].dataType, T.StringType)
        row = parsed.select(
            F.col("event_ts").cast("string").alias("event_ts_utc"),
            "raw_payload",
        ).first()
        self.assertEqual("2026-10-27 12:00:00", row["event_ts_utc"])

    # ------------------------------------------------------------------ #
    # Encoding / JSON shape
    # ------------------------------------------------------------------ #
    def test_encoding_and_json_failures(self):
        self.assert_reason(b'{"event_id":', "invalid_json")
        self.assert_reason(b"", "empty_payload")
        self.assert_reason(None, "null_payload")
        self.assert_reason(b"{}", "empty_json_object")
        self.assert_reason(b"[]", "json_array")
        self.assert_reason(b'"not-an-object"', "json_scalar")
        self.assert_reason(
            b'{"event_id": "first", "event_id": "second"}',
            "duplicate_json_keys",
        )
        self.assert_reason(
            b"\xef\xbb\xbf" + encode(valid_event()), "utf8_bom"
        )
        self.assert_reason(b'{"event_id": "\xff"}', "invalid_utf8")
        parsed = self._parse(b'{"event_id": "\xff"}')
        self.assertEqual(
            b'{"event_id": "\xff"}',
            parsed.select("raw_value").first()[0],
        )

    def test_missing_kafka_timestamp(self):
        self.assert_reason(encode(valid_event()), "missing_kafka_timestamp", ts=None)

    # ------------------------------------------------------------------ #
    # Field-level validation
    # ------------------------------------------------------------------ #
    def test_event_id_failures(self):
        self.assert_reason(encode(self.without("event_id")), "missing_event_id")
        self.assert_reason(
            encode(self.with_change(event_id=None)), "missing_event_id"
        )
        self.assert_reason(
            encode(self.with_change(event_id="")), "invalid_event_id"
        )
        self.assert_reason(
            encode(self.with_change(event_id={"bad": "type"})),
            "invalid_event_id",
        )
        wrong_name = valid_event()
        wrong_name["Event_ID"] = wrong_name.pop("event_id")
        self.assert_reason(encode(wrong_name), "missing_event_id")
        self.assert_reason(
            encode(self.with_change(event_id="x" * 1024)),
            "event_id_too_long",
        )
        self.assert_reason(
            encode(self.with_change(event_id="evt-\x00-\n")),
            "event_id_control_characters",
        )

    def test_event_ts_failures(self):
        now = NOW_DT
        cases = [
            (self.without("event_ts"), "missing_event_ts"),
            (self.with_change(event_ts=None), "missing_event_ts"),
            (self.with_change(event_ts={"bad": "type"}), "wrong_type_event_ts"),
            (self.with_change(event_ts="not-a-timestamp"), "unparseable_event_ts"),
            (self.with_change(event_ts=""), "empty_event_ts"),
            (self.with_change(event_ts=now.date().isoformat()), "event_ts_date_only"),
            (
                self.with_change(event_ts=now.replace(tzinfo=None).isoformat()),
                "event_ts_missing_timezone",
            ),
            (
                self.with_change(event_ts="2026-02-30T12:00:00+00:00"),
                "event_ts_invalid_calendar",
            ),
            (
                self.with_change(event_ts=(now + timedelta(days=3650)).isoformat()),
                "event_ts_in_future",
            ),
            (
                self.with_change(event_ts="1970-01-01T00:00:00+00:00"),
                "event_ts_too_old",
            ),
        ]
        for event, reason in cases:
            with self.subTest(reason=reason):
                self.assert_reason(encode(event), reason)

    def test_event_ts_epoch_millis_is_accepted(self):
        self.assert_reason(
            encode(self.with_change(event_ts=str(NOW * 1000))), None
        )

    def test_event_ts_out_of_range_epoch_millis(self):
        # A digit string too large for the accepted window must still be
        # rejected, not silently accepted as NULL-parsed.
        self.assert_reason(
            encode(self.with_change(event_ts="9" * 19)),
            "event_ts_invalid_calendar",
        )

    def test_event_ts_boundaries_and_z_suffix(self):
        now = NOW_DT
        self.assert_reason(
            encode(self.with_change(event_ts=(now + timedelta(minutes=4)).isoformat())),
            None,
        )
        self.assert_reason(
            encode(self.with_change(event_ts=(now + timedelta(minutes=6)).isoformat())),
            "event_ts_in_future",
        )
        self.assert_reason(
            encode(self.with_change(event_ts=(now - timedelta(days=29)).isoformat())),
            None,
        )
        self.assert_reason(
            encode(self.with_change(event_ts=(now - timedelta(days=31)).isoformat())),
            "event_ts_too_old",
        )
        self.assert_reason(
            encode(
                self.with_change(
                    event_ts=now.replace(microsecond=0)
                    .isoformat()
                    .replace("+00:00", "Z")
                )
            ),
            None,
        )
        self.assert_reason(
            encode(
                self.with_change(
                    event_ts=(now + timedelta(minutes=5)).isoformat()
                )
            ),
            None,
        )
        self.assert_reason(
            encode(
                self.with_change(event_ts=(now - timedelta(days=30)).isoformat())
            ),
            None,
        )

    def test_schema_version_required(self):
        self.assert_reason(
            encode(self.without("schema_version")), "missing_required_fields"
        )

    def test_producer_id_failures(self):
        self.assert_reason(
            encode(self.with_change(producer_id="")), "invalid_producer_id"
        )
        self.assert_reason(
            encode(self.with_change(producer_id={"bad": "type"})),
            "invalid_producer_id",
        )

    def test_schema_version_values(self):
        self.assert_reason(
            encode(self.with_change(schema_version=3)), "invalid_schema_version"
        )
        self.assert_reason(
            encode(self.with_change(schema_version="2")),
            "invalid_schema_version",
        )

    def test_shape_failures(self):
        both_missing = valid_event()
        both_missing.pop("event_id")
        both_missing.pop("event_ts")
        self.assert_reason(encode(both_missing), "missing_event_id")
        self.assert_reason(
            encode(self.without("producer_id")), "missing_producer_id"
        )
        self.assert_reason(
            encode(self.with_change(unexpected_field=1)), "extra_fields"
        )

    def test_sequence_number(self):
        self.assert_reason(
            encode(self.with_change(sequence_number={"bad": "type"})),
            "invalid_sequence_number",
        )
        self.assert_reason(
            encode(self.with_change(sequence_number=-1)),
            "non_positive_sequence_number",
        )
        self.assert_reason(
            encode(self.with_change(sequence_number=0)),
            "non_positive_sequence_number",
        )
        self.assert_reason(encode(self.with_change(sequence_number=1)), None)

    def test_customer_and_product_ids(self):
        for field, reason in [
            ("customer_id", "invalid_customer_id"),
            ("product_id", "invalid_product_id"),
        ]:
            with self.subTest(field=field):
                self.assert_reason(
                    encode(self.with_change(**{field: {"bad": "type"}})), reason
                )
                self.assert_reason(
                    encode(self.with_change(**{field: -1})),
                    reason.replace("invalid", "non_positive"),
                )
                self.assert_reason(
                    encode(self.with_change(**{field: 0})),
                    reason.replace("invalid", "non_positive"),
                )

    def test_quantity(self):
        self.assert_reason(
            encode(self.with_change(quantity={"bad": "type"})),
            "invalid_quantity",
        )
        self.assert_reason(
            encode(self.with_change(quantity=1.5)), "fractional_quantity"
        )
        self.assert_reason(
            encode(self.with_change(quantity=-1)), "non_positive_quantity"
        )
        self.assert_reason(
            encode(self.with_change(quantity=0)), "non_positive_quantity"
        )

    def test_money(self):
        self.assert_reason(
            encode(self.with_change(unit_price={"bad": "type"})),
            "invalid_unit_price",
        )
        self.assert_reason(
            encode(self.with_change(unit_price=-1.0)),
            "non_positive_unit_price",
        )
        self.assert_reason(
            encode(self.with_change(unit_price=0.0)),
            "non_positive_unit_price",
        )
        self.assert_reason(
            with_raw_token(valid_event(), "unit_price", "1e400"),
            "non_finite_unit_price",
        )
        self.assert_reason(
            encode(self.with_change(total_amount={"bad": "type"})),
            "invalid_total_amount",
        )
        self.assert_reason(
            encode(self.with_change(total_amount=-1.0)),
            "non_positive_total_amount",
        )
        self.assert_reason(
            encode(self.with_change(total_amount=0.0)),
            "non_positive_total_amount",
        )
        self.assert_reason(
            with_raw_token(valid_event(), "total_amount", "1e400"),
            "non_finite_total_amount",
        )
        self.assert_reason(
            encode(self.with_change(total_amount=309.98)),
            "inconsistent_total_amount",
        )

    def test_enums(self):
        self.assert_reason(
            encode(self.without("event_type")), "missing_event_type"
        )
        self.assert_reason(
            encode(self.with_change(event_type="unknown_event")),
            "unknown_event_type",
        )
        self.assert_reason(
            encode(self.with_change(event_type="")), "invalid_event_type"
        )
        self.assert_reason(
            encode(self.with_change(event_type={"bad": "type"})),
            "invalid_event_type",
        )
        self.assert_reason(
            encode(self.without("product_category")), "missing_product_category"
        )
        self.assert_reason(
            encode(self.with_change(product_category="toys")),
            "unknown_product_category",
        )
        self.assert_reason(
            encode(self.with_change(product_category="")),
            "invalid_product_category",
        )
        self.assert_reason(
            encode(self.with_change(product_category={"bad": "type"})),
            "invalid_product_category",
        )

    def test_non_numeric_numeric_fields(self):
        event = valid_event()
        for field in (
            "sequence_number",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
        ):
            event[field] = "not-a-number"
        self.assert_reason(encode(event), "invalid_sequence_number")

    # ------------------------------------------------------------------ #
    # Refunds / v2
    # ------------------------------------------------------------------ #
    def test_v1_refund_validation(self):
        refund = self.with_change(event_type="refund")
        self.assert_reason(encode(refund), "invalid_original_order_id")

        refund = self.with_change(
            event_type="refund",
            original_order_id="ord-123",
            refund_amount=1.0,
        )
        self.assert_reason(encode(refund), "inconsistent_refund_amount")

        refund = self.with_change(
            event_type="refund",
            original_order_id="ord-123",
            refund_amount=299.98,
        )
        self.assert_reason(encode(refund), None)

    def test_v2_required_and_extra_fields(self):
        missing = valid_event_v2()
        missing.pop("session_id")
        self.assert_reason(encode(missing), "missing_required_fields")
        extra = valid_event_v2()
        extra["unexpected_field"] = 1
        self.assert_reason(encode(extra), "extra_fields")

    def test_v2_money_and_enums(self):
        bad_total = valid_event_v2()
        bad_total["total_amount"] = round(bad_total["total_amount"] + 10.0, 2)
        self.assert_reason(encode(bad_total), "inconsistent_total_amount")
        negative_discount = valid_event_v2()
        negative_discount["discount_amount"] = -1.0
        self.assert_reason(encode(negative_discount), "negative_discount_amount")
        unknown_channel = valid_event_v2()
        unknown_channel["channel"] = "carrier_pigeon"
        self.assert_reason(encode(unknown_channel), "unknown_channel")
        unknown_payment = valid_event_v2()
        unknown_payment["payment_method"] = "cash"
        self.assert_reason(encode(unknown_payment), "unknown_payment_method")

    def test_v2_refund_fields(self):
        refund = valid_event_v2("refund")
        refund.pop("original_order_id")
        self.assert_reason(encode(refund), "invalid_original_order_id")
        refund = valid_event_v2("refund")
        refund["refund_amount"] = 1.0
        self.assert_reason(encode(refund), "inconsistent_refund_amount")

    def test_refund_amount_failures(self):
        refund = self.with_change(
            event_type="refund", original_order_id="ord-123"
        )
        self.assert_reason(encode(refund), "invalid_refund_amount")
        self.assert_reason(
            encode(self.with_change(
                event_type="refund",
                original_order_id="ord-123",
                refund_amount={"bad": "type"},
            )),
            "invalid_refund_amount",
        )
        self.assert_reason(
            encode(self.with_change(
                event_type="refund",
                original_order_id="ord-123",
                refund_amount=-1.0,
            )),
            "non_positive_refund_amount",
        )
        self.assert_reason(
            with_raw_token(
                self.with_change(
                    event_type="refund",
                    original_order_id="ord-123",
                    refund_amount=1.0,
                ),
                "refund_amount",
                "1e400",
            ),
            "non_finite_refund_amount",
        )

    def test_v2_enum_and_optional_failures(self):
        currency = valid_event_v2()
        currency["currency"] = "BTC"
        self.assert_reason(encode(currency), "unknown_currency")
        currency = valid_event_v2()
        currency["currency"] = ""
        self.assert_reason(encode(currency), "invalid_currency")
        segment = valid_event_v2()
        segment["customer_segment"] = "tin"
        self.assert_reason(encode(segment), "unknown_customer_segment")
        device = valid_event_v2()
        device["device_type"] = "toaster"
        self.assert_reason(encode(device), "unknown_device_type")
        campaign = valid_event_v2()
        campaign["campaign_id"] = {"bad": "type"}
        self.assert_reason(encode(campaign), "invalid_campaign_id")

    def test_v2_money_failures(self):
        missing_tax = valid_event_v2()
        missing_tax["tax_amount"] = None
        self.assert_reason(encode(missing_tax), "invalid_tax_amount")
        negative_tax = valid_event_v2()
        negative_tax["tax_amount"] = -1.0
        self.assert_reason(encode(negative_tax), "negative_tax_amount")
        infinite_shipping = valid_event_v2()
        self.assert_reason(
            with_raw_token(infinite_shipping, "shipping_amount", "1e400"),
            "non_finite_shipping_amount",
        )

    # ------------------------------------------------------------------ #
    # Kafka key and duplicates
    # ------------------------------------------------------------------ #
    def test_kafka_key(self):
        payload = encode(valid_event())
        self.assert_reason(payload, "null_key", key=None)
        self.assert_reason(payload, "empty_key", key="")
        self.assert_reason(payload, "wrong_key", key="9999")

    def test_duplicate_event_id_keeps_newest(self):
        older = valid_event()
        older["event_id"] = "dup-1"
        older["event_ts"] = (NOW_DT - timedelta(hours=1)).isoformat()
        newer = valid_event()
        newer["event_id"] = "dup-1"
        newer["event_ts"] = NOW_DT.isoformat()

        rows = [
            ("events", 0, 0, encode(older), b"4321", NOW_DT),
            ("events", 0, 1, encode(newer), b"4321", NOW_DT),
        ]
        schema = T.StructType(
            [
                T.StructField("topic", T.StringType()),
                T.StructField("partition", T.IntegerType()),
                T.StructField("offset", T.LongType()),
                T.StructField("value", T.BinaryType()),
                T.StructField("key", T.BinaryType()),
                T.StructField("timestamp", T.TimestampType()),
            ]
        )
        df = self.spark.createDataFrame(rows, schema)
        classified = add_duplicate_rejections(
            add_reject_reason_native(parse_payload(df), fallback_now_epoch=NOW)
        )
        reasons = {
            row["kafka_offset"]: row["reject_reason"]
            for row in classified.select("kafka_offset", "reject_reason").collect()
        }
        self.assertEqual("duplicate_event_id", reasons[0])
        self.assertIsNone(reasons[1])

    def test_duplicate_valid_row_beats_rejected_row(self):
        invalid = valid_event()
        invalid["event_id"] = "dup-2"
        invalid["product_category"] = "toys"
        valid = valid_event()
        valid["event_id"] = "dup-2"
        valid["event_ts"] = (NOW_DT - timedelta(hours=1)).isoformat()

        rows = [
            ("events", 0, 0, encode(invalid), b"4321", NOW_DT),
            ("events", 0, 1, encode(valid), b"4321", NOW_DT),
        ]
        schema = T.StructType(
            [
                T.StructField("topic", T.StringType()),
                T.StructField("partition", T.IntegerType()),
                T.StructField("offset", T.LongType()),
                T.StructField("value", T.BinaryType()),
                T.StructField("key", T.BinaryType()),
                T.StructField("timestamp", T.TimestampType()),
            ]
        )
        df = self.spark.createDataFrame(rows, schema)
        classified = add_duplicate_rejections(
            add_reject_reason_native(parse_payload(df), fallback_now_epoch=NOW)
        )
        reasons = {
            row["kafka_offset"]: row["reject_reason"]
            for row in classified.select("kafka_offset", "reject_reason").collect()
        }
        self.assertEqual("unknown_product_category", reasons[0])
        self.assertIsNone(reasons[1])


@unittest.skipUnless(HAVE_PYSPARK, "pyspark is required for schema tests")
class SchemaRegistryTest(unittest.TestCase):
    def test_silver_event_ts_is_timestamp_and_partitioned(self):
        ddl = get_create_table_ddl("nessie.streaming.events")
        self.assertIn("event_ts TIMESTAMP", ddl)
        self.assertIn("PARTITIONED BY (days(event_ts))", ddl)

    def test_rejected_table_preserves_raw_bytes(self):
        ddl = get_rejected_table_ddl("nessie.streaming.events_rejected")
        self.assertIn("raw_value", ddl)
        self.assertIn("BINARY", ddl)
        self.assertIn("raw_payload_base64", ddl)
        self.assertIn("STRING", ddl)

    def test_event_json_schema_keeps_event_ts_as_string(self):
        schema = get_event_schema()
        self.assertIsInstance(schema["event_ts"].dataType, T.StringType)

    def test_target_columns_match_all_fields(self):
        self.assertEqual(
            get_target_columns(), [field.name for field in ALL_FIELDS]
        )


if __name__ == "__main__":
    unittest.main()
