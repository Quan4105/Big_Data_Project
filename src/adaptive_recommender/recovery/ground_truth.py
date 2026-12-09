"""P8 ground truth for the recovery tests: what ``session_intent_v2`` MUST contain after a replay.

The replay producer is deterministic (one worker: the first ``limit`` events of the export in file order, optionally restricted to
export days). ``expected_windows`` re-reads the same export, applies the stream's validity rules (same checks as
``stream_events.classify`` that can fail for historical events), keeps the first copy of every ``event_id`` and aggregates with
``common.scoring.aggregate_events_to_windows`` (the pure-Python twin of the stream aggregation, 30-min epoch-aligned windows).
``compare`` then returns missing keys, extra keys and value mismatches against the rows actually read from Cassandra.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from adaptive_recommender.common import keys, scoring
from adaptive_recommender.common.event_ids import replay_event_id
from adaptive_recommender.common.schemas import EVENT_TYPES

WINDOW_MINUTES = 30
Key = tuple[str, str, str, datetime]


@dataclass(frozen=True)
class Segment:
    """One producer invocation: the first ``limit`` events of ``days`` (inclusive export day range, None = all days)."""

    limit: int
    days: tuple[int, int] | None = None


def parse_segments(text: str) -> list[Segment]:
    """``"500000"`` or ``"50000,20000@10-10"`` (limit[@first-last])."""
    out = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        limit, _, days = part.partition("@")
        rng = None
        if days:
            a, _, b = days.partition("-")
            rng = (int(a), int(b or a))
        out.append(Segment(int(limit), rng))
    return out


def _time(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def invalid_reason(event: Mapping[str, Any]) -> str | None:
    """The subset of ``stream_events.classify`` rules that can apply to an exported historical event."""
    eid = event.get("event_id")
    if eid is None or not str(eid).strip():
        return "missing_event_id"
    if event.get("event_time") is None:
        return "missing_event_time"
    if event.get("event_type") not in EVENT_TYPES:
        return "invalid_event_type"
    pid = event.get("product_id")
    if pid is None or pid <= 0:
        return "invalid_product_id"
    price = event.get("price")
    if price is not None and price < 0:
        return "negative_price"
    if keys.user_key_of(event.get("user_id"), event.get("user_session")) is None:
        return "missing_user_key"
    if keys.category_key_of(event.get("category_code"), event.get("category_id")) is None:
        return "missing_category_key"
    return None


def sent_events(input_path: Path | str, segments: Sequence[Segment]) -> Iterator[dict[str, Any]]:
    """The events the producer sends for these segments, in order (event ids as the producer builds them)."""
    from adaptive_recommender.streaming.replay_producer import iter_source

    source_name = Path(input_path).name
    for seg in segments:
        sent = 0
        for row_number, raw in iter_source(Path(input_path), seg.days):
            if sent >= seg.limit:
                break
            event = dict(raw)
            if not event.get("event_id"):
                event["event_id"] = replay_event_id(source_name, row_number)
            sent += 1
            yield event


def expected_windows(events: Iterable[Mapping[str, Any]], session_weights: Mapping[str, float]) -> tuple[dict[Key, dict[str, Any]], dict[str, int]]:
    """Ground-truth rows keyed by (user_key, user_session, category_key, window_start) plus counters."""
    stats = {"events_sent": 0, "invalid": 0, "duplicate_event_ids": 0, "accepted": 0}
    reasons: dict[str, int] = {}
    seen: set[str] = set()
    prepared = []
    for e in events:
        stats["events_sent"] += 1
        reason = invalid_reason(e)
        if reason:
            stats["invalid"] += 1
            reasons[reason] = reasons.get(reason, 0) + 1
            continue
        if e["event_id"] in seen:
            stats["duplicate_event_ids"] += 1
            continue
        seen.add(e["event_id"])
        stats["accepted"] += 1
        prepared.append({"user_key": keys.user_key_of(e.get("user_id"), e.get("user_session")),
                         "user_session": keys.session_key_of(e.get("user_session")),
                         "category_key": keys.category_key_of(e.get("category_code"), e.get("category_id")),
                         "event_type": e["event_type"], "event_time": _time(e["event_time"])})
    rows = scoring.aggregate_events_to_windows(prepared, WINDOW_MINUTES, session_weights)
    table = {(r["user_key"], r["user_session"], r["category_key"], r["window_start"]): r for r in rows}
    return table, {**stats, "invalid_by_reason": reasons}  # type: ignore[dict-item]


def compare(expected: Mapping[Key, Mapping[str, Any]], actual: Mapping[Key, Mapping[str, Any]], *, tol: float = 1e-6, sample: int = 5) -> dict[str, Any]:
    """Missing / extra keys and raw_score / event_count mismatches (Cassandra rows vs ground truth)."""
    missing = [k for k in expected if k not in actual]
    extra = [k for k in actual if k not in expected]
    score_bad, count_bad = [], []
    for k, e in expected.items():
        a = actual.get(k)
        if a is None:
            continue
        if not math.isclose(float(a["raw_score"]), float(e["raw_score"]), rel_tol=0, abs_tol=tol):
            score_bad.append((k, e["raw_score"], a["raw_score"]))
        if int(a["event_count"]) != int(e["event_count"]):
            count_bad.append((k, e["event_count"], a["event_count"]))

    def show(k: Key) -> str:
        return f"{k[0]}|{k[1]}|{k[2]}|{k[3].isoformat()}"

    return {
        "expected_rows": len(expected), "actual_rows": len(actual),
        "expected_event_count_sum": sum(int(r["event_count"]) for r in expected.values()),
        "actual_event_count_sum": sum(int(r["event_count"]) for r in actual.values()),
        "missing_keys": len(missing), "extra_keys": len(extra),
        "raw_score_mismatches": len(score_bad), "event_count_mismatches": len(count_bad),
        "equal": not (missing or extra or score_bad or count_bad),
        "samples": {"missing": [show(k) for k in missing[:sample]], "extra": [show(k) for k in extra[:sample]],
                    "raw_score": [{"key": show(k), "expected": e, "actual": a} for k, e, a in score_bad[:sample]],
                    "event_count": [{"key": show(k), "expected": e, "actual": a} for k, e, a in count_bad[:sample]]},
    }
