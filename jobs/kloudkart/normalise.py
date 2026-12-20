"""Normalising the feed's values, with built-in functions only (no UDFs).

Each function maps a raw text column to a clean value, or to NULL when the value cannot be
read; it never fills in a plausible default. The rules follow data_findings.md. Business
decisions still open are marked as such and kept reversible.
"""
from pyspark.sql import Column
from pyspark.sql import functions as F

# Event-type spellings (finding 3): letters only, lower case -> canonical type.
# 'checkout' counts as a purchase: the team's decision on D11b's evidence (checkout and
# purchase never share a session and product), an assumption Finance must confirm. The raw
# spelling is kept in the tables, so the mapping can be reversed.
EVENT_TYPES = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}


def event_type(c: Column) -> Column:
    """Canonical type, or NULL for a spelling not in EVENT_TYPES."""
    mapping = F.create_map(*[F.lit(x) for kv in EVENT_TYPES.items() for x in kv])
    return F.try_element_at(mapping, F.lower(F.regexp_replace(c, "[^A-Za-z]", "")))


def event_time_utc(c: Column) -> Column:
    """The four readable formats (finding 5), all UTC: 'yyyy-MM-dd HH:mm:ss' with no zone
    (session time zone UTC), ISO with +00:00, epoch milliseconds, and day-first
    'dd/MM/yyyy HH:mm'. Anything else is NULL."""
    trimmed = F.trim(c)
    return (F.when(trimmed.rlike(r"^\d{13}$"), F.timestamp_millis(trimmed.try_cast("bigint")))
            .when(trimmed.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
                  F.try_to_timestamp(trimmed, F.lit("dd/MM/yyyy HH:mm")))
            .when(trimmed.rlike(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$"),
                  trimmed.try_cast("timestamp")))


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
