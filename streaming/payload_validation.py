"""Canonical event contract: field lists, enums, and limits.

This module is the single place where the *business* contract lives. The
Spark-native validation implementation that consumes it lives in
``validate_payload.py``; there is no second Python validator to drift from it.
"""

BASE_REQUIRED_FIELDS = (
    "schema_version",
    "event_id",
    "producer_id",
    "sequence_number",
    "event_type",
    "customer_id",
    "product_id",
    "product_category",
    "quantity",
    "unit_price",
    "total_amount",
    "event_ts",
)

# Kept for callers that still mean the v1 contract.
REQUIRED_FIELDS = BASE_REQUIRED_FIELDS

V2_REQUIRED_FIELDS = BASE_REQUIRED_FIELDS + (
    "session_id",
    "order_id",
    "customer_segment",
    "country",
    "region",
    "product_brand",
    "discount_amount",
    "tax_amount",
    "shipping_amount",
    "currency",
    "channel",
    "device_type",
    "payment_method",
)

V2_OPTIONAL_FIELDS = (
    "campaign_id",
    "promo_code",
    "original_order_id",
    "refund_amount",
    "return_reason",
    "payment_status",
)

# Refund fields are allowed on v1 as well so refund validation does not depend
# on the schema version.
BASE_OPTIONAL_FIELDS = (
    "original_order_id",
    "refund_amount",
    "return_reason",
    "payment_status",
)
BASE_ALLOWED_FIELDS = BASE_REQUIRED_FIELDS + BASE_OPTIONAL_FIELDS

V2_ALLOWED_FIELDS = V2_REQUIRED_FIELDS + V2_OPTIONAL_FIELDS

# Keep these values in sync with producer/app.py and reference/retail_reference.py.
ALLOWED_EVENT_TYPES = frozenset(
    {"view", "add_to_cart", "checkout", "purchase", "refund"}
)
ALLOWED_PRODUCT_CATEGORIES = frozenset(
    {"books", "electronics", "fashion", "home", "sports"}
)
ALLOWED_CUSTOMER_SEGMENTS = frozenset({"bronze", "silver", "gold", "platinum"})
ALLOWED_CURRENCIES = frozenset({"USD", "EUR", "GBP", "CAD", "AUD", "JPY"})
ALLOWED_CHANNELS = frozenset({"web", "mobile_app", "store", "partner"})
ALLOWED_DEVICE_TYPES = frozenset(
    {"desktop", "mobile", "ios", "android", "pos", "api"}
)
ALLOWED_PAYMENT_METHODS = frozenset(
    {"card", "paypal", "apple_pay", "bank_transfer"}
)

MAX_EVENT_ID_LENGTH = 128
TOTAL_AMOUNT_TOLERANCE = 0.01
