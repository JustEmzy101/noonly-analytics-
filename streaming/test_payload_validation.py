import copy
import json
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from payload_validation import classify_payload


NOW = int(datetime(2026, 10, 27, 12, 0, tzinfo=timezone.utc).timestamp())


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
        "event_ts": datetime.fromtimestamp(NOW, tz=timezone.utc).isoformat(),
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
        "event_ts": datetime.fromtimestamp(NOW, tz=timezone.utc).isoformat(),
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


class PayloadValidationTest(unittest.TestCase):
    def classify(self, payload, key="4321"):
        return classify_payload(payload, key, NOW)

    def with_change(self, **changes):
        event = copy.deepcopy(valid_event())
        event.update(changes)
        return event

    def without(self, field):
        event = copy.deepcopy(valid_event())
        event.pop(field)
        return event

    def assert_raw(self, raw, reason, key="4321"):
        self.assertEqual(reason, classify_payload(raw, key, NOW))

    def test_valid_event(self):
        self.assertIsNone(self.classify(encode(valid_event())))

    def test_encoding_and_json_failures(self):
        self.assert_raw(b'{"event_id":', "invalid_json")
        self.assert_raw(b"", "empty_payload")
        self.assert_raw(None, "null_payload")
        self.assert_raw(b"{}", "empty_json_object")
        self.assert_raw(b"[]", "json_array")
        self.assert_raw(b'"not-an-object"', "json_scalar")
        self.assert_raw(
            b'{"event_id": "first", "event_id": "second"}',
            "duplicate_json_keys",
        )
        self.assert_raw(b"\xef\xbb\xbf" + encode(valid_event()), "utf8_bom")
        self.assert_raw(b'{"event_id": "\xff"}', "invalid_utf8")

    def test_event_id_failures(self):
        self.assertEqual(
            "missing_event_id", self.classify(encode(self.without("event_id")))
        )
        self.assertEqual(
            "missing_event_id",
            self.classify(encode(self.with_change(event_id=None))),
        )
        self.assertEqual(
            "invalid_event_id",
            self.classify(encode(self.with_change(event_id=""))),
        )
        self.assertEqual(
            "invalid_event_id",
            self.classify(encode(self.with_change(event_id={"bad": "type"}))),
        )
        wrong_name = copy.deepcopy(valid_event())
        wrong_name["Event_ID"] = wrong_name.pop("event_id")
        self.assertEqual("missing_event_id", self.classify(encode(wrong_name)))
        self.assertEqual(
            "event_id_too_long",
            self.classify(encode(self.with_change(event_id="x" * 1024))),
        )
        self.assertEqual(
            "event_id_control_characters",
            self.classify(encode(self.with_change(event_id="evt-\x00-\n"))),
        )

    def test_event_ts_failures(self):
        now = datetime.fromtimestamp(NOW, tz=timezone.utc)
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
            (self.with_change(event_ts=str(NOW * 1000)), "event_ts_epoch_millis"),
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
                self.assertEqual(reason, self.classify(encode(event)))

    def test_event_ts_boundaries_and_z_suffix(self):
        now = datetime.fromtimestamp(NOW, tz=timezone.utc)
        self.assertIsNone(
            self.classify(encode(self.with_change(event_ts=(now + timedelta(minutes=4)).isoformat())))
        )
        self.assertEqual(
            "event_ts_in_future",
            self.classify(
                encode(self.with_change(event_ts=(now + timedelta(minutes=6)).isoformat()))
            ),
        )
        self.assertIsNone(
            self.classify(encode(self.with_change(event_ts=(now - timedelta(days=29)).isoformat())))
        )
        self.assertEqual(
            "event_ts_too_old",
            self.classify(
                encode(self.with_change(event_ts=(now - timedelta(days=31)).isoformat()))
            ),
        )
        self.assertIsNone(
            self.classify(
                encode(
                    self.with_change(
                        event_ts=now.replace(microsecond=0).isoformat().replace("+00:00", "Z")
                    )
                )
            )
        )

    def test_schema_version_required(self):
        self.assertEqual(
            "missing_required_fields",
            self.classify(encode(self.without("schema_version"))),
        )

    def test_v1_refund_validation(self):
        refund = self.with_change(event_type="refund")
        self.assertEqual(
            "invalid_original_order_id", self.classify(encode(refund))
        )

        refund = self.with_change(
            event_type="refund",
            original_order_id="ord-123",
            refund_amount=1.0,
        )
        self.assertEqual(
            "inconsistent_refund_amount", self.classify(encode(refund))
        )

        refund = self.with_change(
            event_type="refund",
            original_order_id="ord-123",
            refund_amount=299.98,
        )
        self.assertIsNone(self.classify(encode(refund)))

    def test_shape_failures(self):
        both_missing = copy.deepcopy(valid_event())
        both_missing.pop("event_id")
        both_missing.pop("event_ts")
        self.assertEqual("missing_event_id", self.classify(encode(both_missing)))
        self.assertEqual(
            "missing_producer_id",
            self.classify(encode(self.without("producer_id"))),
        )
        self.assertEqual(
            "extra_fields",
            self.classify(encode(self.with_change(unexpected_field=1))),
        )

    def test_sequence_number(self):
        self.assertEqual(
            "invalid_sequence_number",
            self.classify(encode(self.with_change(sequence_number={"bad": "type"}))),
        )
        self.assertEqual(
            "non_positive_sequence_number",
            self.classify(encode(self.with_change(sequence_number=-1))),
        )
        self.assertEqual(
            "non_positive_sequence_number",
            self.classify(encode(self.with_change(sequence_number=0))),
        )
        self.assertIsNone(
            self.classify(encode(self.with_change(sequence_number=1)))
        )

    def test_customer_and_product_ids(self):
        for field, reason in [
            ("customer_id", "invalid_customer_id"),
            ("product_id", "invalid_product_id"),
        ]:
            with self.subTest(field=field):
                self.assertEqual(
                    reason,
                    self.classify(encode(self.with_change(**{field: {"bad": "type"}}))),
                )
                self.assertEqual(
                    reason.replace("invalid", "non_positive"),
                    self.classify(encode(self.with_change(**{field: -1}))),
                )
                self.assertEqual(
                    reason.replace("invalid", "non_positive"),
                    self.classify(encode(self.with_change(**{field: 0}))),
                )

    def test_quantity(self):
        self.assertEqual(
            "invalid_quantity",
            self.classify(encode(self.with_change(quantity={"bad": "type"}))),
        )
        self.assertEqual(
            "fractional_quantity",
            self.classify(encode(self.with_change(quantity=1.5))),
        )
        self.assertEqual(
            "non_positive_quantity",
            self.classify(encode(self.with_change(quantity=-1))),
        )
        self.assertEqual(
            "non_positive_quantity",
            self.classify(encode(self.with_change(quantity=0))),
        )

    def test_money(self):
        self.assertEqual(
            "invalid_unit_price",
            self.classify(encode(self.with_change(unit_price={"bad": "type"}))),
        )
        self.assertEqual(
            "non_positive_unit_price",
            self.classify(encode(self.with_change(unit_price=-1.0))),
        )
        self.assertEqual(
            "non_positive_unit_price",
            self.classify(encode(self.with_change(unit_price=0.0))),
        )
        self.assertEqual(
            "non_finite_unit_price",
            self.classify(encode(self.with_change(unit_price=float("nan")))),
        )
        self.assertEqual(
            "invalid_total_amount",
            self.classify(encode(self.with_change(total_amount={"bad": "type"}))),
        )
        self.assertEqual(
            "non_positive_total_amount",
            self.classify(encode(self.with_change(total_amount=-1.0))),
        )
        self.assertEqual(
            "non_positive_total_amount",
            self.classify(encode(self.with_change(total_amount=0.0))),
        )
        self.assertEqual(
            "non_finite_total_amount",
            self.classify(encode(self.with_change(total_amount=float("inf")))),
        )
        self.assertEqual(
            "inconsistent_total_amount",
            self.classify(encode(self.with_change(total_amount=309.98))),
        )

    def test_enums(self):
        self.assertEqual(
            "missing_event_type", self.classify(encode(self.without("event_type")))
        )
        self.assertEqual(
            "unknown_event_type",
            self.classify(encode(self.with_change(event_type="unknown_event"))),
        )
        self.assertEqual(
            "invalid_event_type",
            self.classify(encode(self.with_change(event_type=""))),
        )
        self.assertEqual(
            "invalid_event_type",
            self.classify(encode(self.with_change(event_type={"bad": "type"}))),
        )
        self.assertEqual(
            "missing_product_category",
            self.classify(encode(self.without("product_category"))),
        )
        self.assertEqual(
            "unknown_product_category",
            self.classify(encode(self.with_change(product_category="toys"))),
        )
        self.assertEqual(
            "invalid_product_category",
            self.classify(encode(self.with_change(product_category=""))),
        )
        self.assertEqual(
            "invalid_product_category",
            self.classify(encode(self.with_change(product_category={"bad": "type"}))),
        )

    def test_non_numeric_numeric_fields(self):
        event = copy.deepcopy(valid_event())
        for field in (
            "sequence_number",
            "customer_id",
            "product_id",
            "quantity",
            "unit_price",
            "total_amount",
        ):
            event[field] = "not-a-number"
        self.assertEqual("invalid_sequence_number", self.classify(encode(event)))

    def test_valid_v2_event_and_refund(self):
        self.assertIsNone(self.classify(encode(valid_event_v2())))
        self.assertIsNone(self.classify(encode(valid_event_v2("refund"))))

    def test_v2_required_and_extra_fields(self):
        missing = valid_event_v2()
        missing.pop("session_id")
        self.assertEqual("missing_required_fields", self.classify(encode(missing)))
        extra = valid_event_v2()
        extra["unexpected_field"] = 1
        self.assertEqual("extra_fields", self.classify(encode(extra)))

    def test_v2_money_and_enums(self):
        bad_total = valid_event_v2()
        bad_total["total_amount"] = round(bad_total["total_amount"] + 10.0, 2)
        self.assertEqual("inconsistent_total_amount", self.classify(encode(bad_total)))
        negative_discount = valid_event_v2()
        negative_discount["discount_amount"] = -1.0
        self.assertEqual("negative_discount_amount", self.classify(encode(negative_discount)))
        unknown_channel = valid_event_v2()
        unknown_channel["channel"] = "carrier_pigeon"
        self.assertEqual("unknown_channel", self.classify(encode(unknown_channel)))
        unknown_payment = valid_event_v2()
        unknown_payment["payment_method"] = "cash"
        self.assertEqual("unknown_payment_method", self.classify(encode(unknown_payment)))

    def test_v2_refund_fields(self):
        refund = valid_event_v2("refund")
        refund.pop("original_order_id")
        self.assertEqual("invalid_original_order_id", self.classify(encode(refund)))
        refund = valid_event_v2("refund")
        refund["refund_amount"] = 1.0
        self.assertEqual("inconsistent_refund_amount", self.classify(encode(refund)))

    def test_key(self):
        payload = encode(valid_event())
        self.assertEqual("null_key", classify_payload(payload, None, NOW))
        self.assertEqual("empty_key", classify_payload(payload, "", NOW))
        self.assertEqual("wrong_key", classify_payload(payload, "9999", NOW))


if __name__ == "__main__":
    unittest.main()
