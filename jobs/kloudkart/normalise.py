"""Normalising the feed's values, with built-in functions only (no UDFs).

Each function maps a raw text column to a clean value, or to NULL when the value cannot be
read; it never fills in a plausible default. The rules follow data_findings.md.
The one rule that waits on the client, 'checkout' counted as a purchase, is bounded in
data_findings.md finding 3 ("What the pipeline does") and in feed_contract.EVENT_TYPES: if
Finance says no, that one entry is deleted and the tables recounted from event_sources.
plain_rules.py has a plain-Python port of each function here, under the same name, for the
poller; jobs/tests/compare_engines.py checks that both engines give the same rows.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

from kloudkart.feed_contract import EVENT_TYPES

# ISO date and time, 'T' or a space between, optional fraction and zone (Z, +hh:mm, +hhmm).
ISO_TIME = r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$"


def event_type(c: Column) -> Column:
    """Canonical type, or NULL for a spelling not in EVENT_TYPES."""
    mapping = F.create_map(*[F.lit(part) for pair in EVENT_TYPES.items() for part in pair])
    return F.try_element_at(mapping, F.lower(F.regexp_replace(c, "[^A-Za-z]", "")))


def event_time_utc(c: Column) -> Column:
    """The four readable formats (finding 5), all UTC: 'yyyy-MM-dd HH:mm:ss' with no zone
    (session time zone UTC), ISO with +00:00, epoch milliseconds, and day-first
    'dd/MM/yyyy HH:mm'. Anything else is NULL."""
    trimmed = F.trim(c)
    return (F.when(trimmed.rlike(r"^\d{13}$"), F.timestamp_millis(trimmed.try_cast("bigint")))
            .when(trimmed.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
                  F.try_to_timestamp(trimmed, F.lit("dd/MM/yyyy HH:mm")))
            .when(trimmed.rlike(ISO_TIME), trimmed.try_cast("timestamp")))


def category(c: Column) -> Column:
    """Spelling only (finding 7): trim, lower case, '&' -> 'and', single spaces."""
    return F.regexp_replace(
        F.regexp_replace(F.lower(F.trim(c)), "&", "and"), r"\s+", " ")


def price(c: Column) -> Column:
    """Finding 8: strip a 'GHS ' prefix and thousands separators; 'null', 'N/A' and blank
    are no price (NULL). The currency is not applied here (GHp is pesewas, finding 1)."""
    digits = F.regexp_replace(F.regexp_replace(F.trim(c), r"(?i)^GHS\s*", ""), ",", "")
    return F.when(F.lower(digits).isin("", "null", "n/a"), F.lit(None)) \
            .otherwise(digits.try_cast("decimal(12,2)"))


def text(c: Column) -> Column:
    """Trimmed text, NULL when blank."""
    return F.when(F.trim(c) != "", F.trim(c))
