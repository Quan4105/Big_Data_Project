"""Pure renderer for the Gate G2 end-to-end evidence report.

This module must not import pyspark, kafka, or cassandra so it can be unit-tested on
the host without Docker. Every verdict line is derived from a real boolean in the
``result`` dict; nothing is printed as passed unless the corresponding check passed.
"""

from __future__ import annotations

from typing import Any

STATUS_PASSED = "PASSED"
STATUS_FAILED = "FAILED"
STATUS_UNCONFIRMED = "UNCONFIRMED"

VERDICT_PREFIX = "VERDICT: GATE G2 VERTICAL SLICE"


def status_label(value: bool | None, unconfirmed_on_false: bool = False) -> str:
    """Map a check outcome to a label.

    ``True`` -> PASSED. ``None`` (not observed) -> UNCONFIRMED. ``False`` -> FAILED, or
    UNCONFIRMED when the check can only be observed, not refuted (e.g. DLQ inspection).
    """
    if value is True:
        return STATUS_PASSED
    if value is None:
        return STATUS_UNCONFIRMED
    return STATUS_UNCONFIRMED if unconfirmed_on_false else STATUS_FAILED


def _top(recs: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    return recs[0] if recs else None


RANKING_CONFIG = "config/ranking.json"


def evaluate_checks(result: dict[str, Any]) -> list[tuple[str, str, bool]]:
    """Return ``[(description, status_label, required)]`` computed from ``result``."""
    expected = result.get("expected_product_id")
    baseline_top = _top(result.get("baseline_recs"))
    adapted_top = _top(result.get("adapted_recs"))

    health_ok = result.get("api_health_ok")

    if adapted_top is None:
        elevated = rank_changed = reason_ok = intent_ok = lifted = None
    else:
        elevated = adapted_top.get("product_id") == expected
        rank_changed = (
            None
            if baseline_top is None
            else baseline_top.get("product_id") != adapted_top.get("product_id")
        )
        reason_ok = adapted_top.get("reason") == "session_intent"  # plan2 section 3.6: largest weighted contribution
        intent = (adapted_top.get("score_components") or {}).get("session_intent")
        intent_ok = None if intent is None else intent > 0
        # the session product's score must rise by (at least) w_session_intent x share (config/ranking.json, plan2 3.6)
        before = next((r for r in (result.get("baseline_recs") or []) if r.get("product_id") == expected), None)
        if before is None or intent is None:
            lifted = None
        else:
            from adaptive_recommender.common.scoring import load_ranking_config

            weight = load_ranking_config(RANKING_CONFIG).weights["session_intent"]
            lifted = (adapted_top.get("score", 0.0) - before.get("score", 0.0)) >= weight * intent - 1e-3

    fallback_ok = result.get("fallback_verified")
    dlq_ok = result.get("dlq_verified")

    return [
        ("Serving API /health returned 200", status_label(health_ok), True),
        (f"Adapted Rank 1 is the session product #{expected}", status_label(elevated), True),
        ("Rank 1 changed between baseline and adapted shelf", status_label(rank_changed), True),
        ("Adapted Rank 1 reason is 'session_intent'", status_label(reason_ok), True),
        ("Adapted Rank 1 has session intent score > 0", status_label(intent_ok), True),
        ("Session product's score rose by w_session_intent x share", status_label(lifted), True),
        ("Cold-start fallback active for anonymous user (fallback=True)", status_label(fallback_ok), True),
        (
            "Invalid probe event observed in the DLQ topic",
            status_label(dlq_ok, unconfirmed_on_false=True),
            True,
        ),
    ]


def _fmt_rec(rank: int, rec: dict[str, Any]) -> list[str]:
    comps = rec.get("score_components") or {}
    score = rec.get("score")
    score_txt = f"{score:.4f}" if isinstance(score, (int, float)) else "n/a"
    lines = [
        f"Rank {rank}: Product #{rec.get('product_id')} | Brand: {rec.get('brand')} | "
        f"Cat: {rec.get('category_code')} | Score: {score_txt} | Reason: {rec.get('reason')}"
    ]
    if comps:
        parts = ", ".join(
            f"{k}={v:.4f}" if isinstance(v, (int, float)) else f"{k}={v}" for k, v in comps.items()
        )
        lines.append(f"  Score Components: {parts}")
    return lines


def _fmt_offsets(offsets: Any) -> str:
    if not offsets:
        return "unavailable"
    if isinstance(offsets, str):
        return offsets
    parts = []
    for topic in sorted(offsets):
        partitions = offsets[topic]
        if isinstance(partitions, dict):
            inner = ", ".join(f"p{p}={partitions[p]}" for p in sorted(partitions, key=lambda x: int(x)))
        else:
            inner = str(partitions)
        parts.append(f"{topic} [{inner}]")
    return "; ".join(parts)


def render_report(result: dict[str, Any]) -> tuple[str, bool]:
    """Render the G2 evidence report. Return ``(text, passed)``.

    ``passed`` is True only when every required check is PASSED.
    """
    checks = evaluate_checks(result)
    passed = all(label == STATUS_PASSED for _, label, required in checks if required)

    prov = result.get("provenance") or {}
    manifest = result.get("stream_manifest") or {}
    offsets = result.get("kafka_offsets") or {}
    rule = "-" * 80
    bar = "=" * 80

    lines: list[str] = [
        bar,
        "MILESTONE GATE G2 VERIFICATION EVIDENCE",
        bar,
        f"Timestamp: {result.get('started_at', 'unknown')}",
        f"Execution Duration: {result.get('duration_s', 'unknown')}s",
        f"git_head: {prov.get('git_head', 'unknown')}",
        f"worktree_dirty: {prov.get('worktree_dirty', 'unknown')}",
        f"worktree_diff_sha256: {prov.get('worktree_diff_sha256', 'unknown')}",
        f"untracked_count: {prov.get('untracked_count', 'unknown')}",
        f"User Tested: {result.get('user_id')}",
        f"Session ID: {result.get('session_id')}",
        "",
        "1. INFRASTRUCTURE & HEALTH",
        rule,
        f"Kafka bootstrap: {result.get('kafka_bootstrap')}",
        f"Cassandra: {result.get('cassandra')}",
        f"API /health: {status_label(result.get('api_health_ok'))} ({result.get('api_storage')})",
        "",
        "2. BASELINE RECOMMENDATIONS (before test events)",
        rule,
    ]
    baseline = result.get("baseline_recs") or []
    if not baseline:
        lines.append("(no baseline recommendations returned)")
    for i, rec in enumerate(baseline[:2], start=1):
        lines.extend(_fmt_rec(i, rec))

    lines += ["", "3. STREAMING CLICKSTREAM INGESTION", rule]
    for i, ev in enumerate(result.get("events") or [], start=1):
        lines.append(
            f"Event {i} ({ev.get('event_type')}): Product #{ev.get('product_id')} "
            f"({ev.get('category_code')}, {ev.get('brand')}) -> produced to {ev.get('topic')}"
            f" | event_id={ev.get('event_id')}"
        )
    lines += [
        f"Kafka startingOffsets (captured before producing): {_fmt_offsets(offsets.get('start'))}",
        f"Kafka offsets consumed up to (Spark progress endOffset): {_fmt_offsets(offsets.get('end'))}",
        "Pipeline Manifest:",
        f"  - Run ID: {manifest.get('run_id')}",
        f"  - Checkpoint: {manifest.get('checkpoint_dir')}",
        f"  - Intents Written to Cassandra: {manifest.get('intents_written')}",
        f"  - DLQ Messages Added: {manifest.get('dlq_messages_added')}",
        f"  - Watermark: {manifest.get('watermark')}",
        "",
        "4. ADAPTIVE RECOMMENDATIONS (after streaming)",
        rule,
    ]
    adapted = result.get("adapted_recs") or []
    if not adapted:
        lines.append("(no adapted recommendations returned)")
    for i, rec in enumerate(adapted[:2], start=1):
        lines.extend(_fmt_rec(i, rec))

    lines += ["", "5. VERIFICATION VERDICTS", rule]
    for description, label, required in checks:
        suffix = "" if required else " (informational)"
        lines.append(f"[{label}] {description}{suffix}")

    lines += [
        bar,
        f"{VERDICT_PREFIX} {STATUS_PASSED if passed else STATUS_FAILED}",
        bar,
        "",
    ]
    return "\n".join(lines), passed
