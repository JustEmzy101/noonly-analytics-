"""Reusable Spark predicates and JSON token helpers for event validation.

Everything here is a pure ``Column`` expression: no DataFrame, SparkSession, or
I/O dependencies. Field-specific rule composition lives in
``validate_payload.py``.

The token helpers exist because Spark 3.5's ``from_json(..., StringType())``
coerces numbers, booleans, arrays, and objects into strings (or nulls) before
validation can inspect the original JSON type. The raw token is used to enforce
the type that the payload actually carried.
"""
import re

from pyspark.sql import Column
from pyspark.sql import functions as F

__all__ = [
    "CONTROL_CHARACTERS",
    "DATE_ONLY",
    "DIGITS",
    "ISO_WITH_TZ",
    "NAIVE_ISO",
    "SCALAR_JSON",
    "blank",
    "is_json_integer",
    "is_json_null",
    "is_json_number",
    "is_json_string",
    "non_finite",
    "trimmed",
]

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


def json_token(raw_payload: Column, field: str) -> Column:
    """Return the raw JSON token for a top-level field, or an empty string."""
    pattern = (
        rf'(?:^\s*\{{|,)\s*"{re.escape(field)}"\s*:\s*'
        rf"({JSON_VALUE_TOKEN})"
    )
    return F.regexp_extract(raw_payload, pattern, 1)


def is_json_string(raw_payload: Column, field: str) -> Column:
    return json_token(raw_payload, field).rlike(r'^"')


def is_json_number(raw_payload: Column, field: str) -> Column:
    return json_token(raw_payload, field).rlike(JSON_NUMBER_TOKEN)


def is_json_integer(raw_payload: Column, field: str) -> Column:
    return json_token(raw_payload, field).rlike(JSON_INTEGER_TOKEN)


def is_json_null(raw_payload: Column, field: str) -> Column:
    return json_token(raw_payload, field) == F.lit("null")


def non_finite(column: Column) -> Column:
    """True for NaN, +Infinity, and -Infinity. Null is not non-finite."""
    return column.isNotNull() & (
        F.isnan(column) | (F.abs(column) > F.lit(DOUBLE_MAX))
    )


def blank(column: Column) -> Column:
    return column.isNull() | (F.length(column) == 0)


def trimmed(raw_payload: Column) -> Column:
    return F.regexp_replace(raw_payload, r"^\s+|\s+$", "")
