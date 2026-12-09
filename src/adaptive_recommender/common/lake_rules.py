"""Shared REES46 lakehouse rules (Plan 2 D-05, D-07, D-12, D-24). Standard library only.

Every module that derives Silver columns or sample sizes imports the expressions from
here, so the profile (P2-T3), Silver (P3-T2), replay export and tests cannot drift
apart (REVIEW-P2-1 carry-over P2-C1).
"""

from __future__ import annotations

import hashlib
from datetime import datetime, timezone

# Source CSV columns, in file order (P2-T1 header check).
COLUMNS = ("event_time", "event_type", "product_id", "category_id", "category_code", "brand", "price",
           "user_id", "user_session")
TS_FORMAT = "yyyy-MM-dd HH:mm:ss z"
MONTH_FILES = {"10": "2019-Oct.csv", "11": "2019-Nov.csv"}
CONTRACT_EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")

# D-12 sample bucket. ``user_id`` is hashed as the STRING read from the CSV (the Silver
# type); casting to bigint first gives different buckets (P2-C1). Null user -> -1.
BUCKET_EXPR = "pmod(xxhash64(user_id), 100)"
SILVER_BUCKET_EXPR = f"CASE WHEN user_id IS NULL THEN -1 ELSE {BUCKET_EXPR} END"
SAMPLES = {"S1": (0, 0), "S10": (0, 9)}  # inclusive bucket ranges; FULL = no filter


def sample_filter(sample: str, column: str = "sample_bucket") -> str | None:
    """SQL predicate selecting a named sample, or None for FULL."""
    if sample == "FULL":
        return None
    if sample not in SAMPLES:
        raise ValueError(f"unknown sample {sample!r}; expected one of {sorted(SAMPLES)} or FULL")
    lo, hi = SAMPLES[sample]
    return f"{column} BETWEEN {lo} AND {hi}"


# D-05 category key.
CATEGORY_KEY_EXPR = "coalesce(category_code, concat('cid:', cast(category_id AS string)))"

# D-07 natural key (dup_ordinal = row_number over identical natural keys); D-24: a null
# user_session is hashed as ''.
NATURAL_KEY = ("user_id", "user_session", "event_time", "event_type", "product_id")
EVENT_TIME_ISO_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"
EVENT_ID_EXPR = (
    "sha2(concat_ws('|', coalesce(user_id, ''), coalesce(user_session, ''), "
    f"date_format(event_time, \"{EVENT_TIME_ISO_FORMAT}\"), event_type, cast(product_id AS string), "
    "cast(dup_ordinal AS string)), 256)"
)

# P3-T2 validity rules, in precedence order (first failing rule is the row's reason).
INVALID_REASONS = ("unparseable_event_time", "invalid_event_type", "invalid_product_id", "negative_price",
                   "missing_user_id")


def natural_event_id(user_id: str | None, user_session: str | None, event_time: datetime, event_type: str,
                     product_id: int, dup_ordinal: int) -> str:
    """Pure-Python reference of ``EVENT_ID_EXPR`` (used by tests and by non-Spark tools)."""
    if event_time.tzinfo is None:
        raise ValueError("event_time must be timezone-aware")
    iso = event_time.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    raw = "|".join([user_id or "", user_session or "", iso, event_type, str(int(product_id)), str(int(dup_ordinal))])
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def month_bounds(month: str) -> tuple[str, str]:
    """[start, end) UTC timestamps of a 2019 source month as SQL literals."""
    if month == "10":
        return "2019-10-01 00:00:00", "2019-11-01 00:00:00"
    if month == "11":
        return "2019-11-01 00:00:00", "2019-12-01 00:00:00"
    raise ValueError(f"month must be '10' or '11', got {month!r}")


OCTOBER_END = "2019-11-01 00:00:00"  # R2: Gold/ALS inputs must be strictly before this instant

# P4A-C2: the precomputed global popularity list is stored as one extra partition of Cassandra
# `category_popularity` (category_key = this value, rank 1..GLOBAL_POPULAR_SIZE); never a real D-05 category key.
GLOBAL_CATEGORY_KEY = "__global__"
GLOBAL_POPULAR_SIZE = 200
