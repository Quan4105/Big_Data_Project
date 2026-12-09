"""P6-T3 metrics (binary relevance, ONE target item per point).

For a point whose target has rank ``r`` in the scored pool (0 = not in the pool at all, always a miss):
``HitRate@K = 1[1 <= r <= K]``, ``NDCG@K = 1/log2(r+1)`` (single relevant item, so IDCG = 1) and ``MRR@K = 1/r`` inside K.
Metrics are means over points; the 95 % interval is a percentile bootstrap over SESSIONS (points of one session are
correlated): ``N_BOOT`` resamples of the sessions with replacement, fixed seed per (system, segment).

Segments: ``all``, ``category_shift``, ``same_category`` and ``purchase_points`` (target event is a purchase). Also reported:
catalog coverage (distinct items in the Top-10 over the catalog size) and the candidate-pool ceiling (share of targets that are
in the scored pool at all: an upper bound for every HitRate of that system).
"""

from __future__ import annotations

import zlib
from typing import Any, Iterable, Mapping, Sequence

import numpy as np
import pandas as pd

KS = (5, 10, 20)
N_BOOT = 200
SEED = 42
SEGMENTS = ("all", "category_shift", "same_category", "purchase_points")
METRICS = ("HitRate", "NDCG", "MRR")


def metric_matrix(ranks: np.ndarray, k: int) -> dict[str, np.ndarray]:
    """Per-point values of the three metrics at ``k`` for an array of target ranks (0 = not in the pool)."""
    ranks = np.asarray(ranks, dtype=float)
    hit = (ranks >= 1) & (ranks <= k)
    safe = np.where(hit, ranks, 1.0)
    return {"HitRate": hit.astype(float), "NDCG": np.where(hit, 1.0 / np.log2(safe + 1.0), 0.0),
            "MRR": np.where(hit, 1.0 / safe, 0.0)}


def segment_mask(df: pd.DataFrame, segment: str) -> pd.Series:
    if segment == "all":
        return pd.Series(True, index=df.index)
    if segment == "category_shift":
        return df["category_shift"].fillna(False).astype(bool)
    if segment == "same_category":
        return df["same_category"].fillna(False).astype(bool)
    if segment == "purchase_points":
        return df["target_event_type"] == "purchase"
    raise ValueError(f"unknown segment {segment!r}")


def bootstrap_ci(session_sums: np.ndarray, session_counts: np.ndarray, rng: np.random.Generator,
                 n_boot: int = N_BOOT) -> tuple[float, float]:
    """95 % percentile interval of ``sum(values) / sum(points)`` when sessions are resampled with replacement."""
    n = len(session_sums)
    if n == 0:
        return float("nan"), float("nan")
    idx = rng.integers(0, n, size=(n_boot, n))
    means = session_sums[idx].sum(axis=1) / session_counts[idx].sum(axis=1)
    return float(np.percentile(means, 2.5)), float(np.percentile(means, 97.5))


def evaluate(df: pd.DataFrame, ks: Sequence[int] = KS, n_boot: int = N_BOOT, seed: int = SEED,
             segments: Iterable[str] = SEGMENTS) -> list[dict[str, Any]]:
    """Metric rows for every (system, segment, K, metric).

    ``df`` columns: ``system``, ``user_session``, ``target_rank``, ``category_shift``, ``same_category``,
    ``target_event_type``. Returns dicts with ``value``, ``ci_low``, ``ci_high``, ``n_points``, ``n_sessions``.
    """
    rows: list[dict[str, Any]] = []
    for system, d in df.groupby("system", sort=True):
        for segment in segments:
            sub = d[segment_mask(d, segment)]
            if sub.empty:
                continue
            codes, _ = pd.factorize(sub["user_session"])
            counts = np.bincount(codes).astype(float)
            rng = np.random.default_rng(seed + zlib.crc32(f"{system}:{segment}".encode("utf-8")))
            for k in ks:
                for name, values in metric_matrix(sub["target_rank"].to_numpy(), k).items():
                    sums = np.bincount(codes, weights=values)
                    lo, hi = bootstrap_ci(sums, counts, rng, n_boot)
                    rows.append({"system": system, "segment": segment, "k": k, "metric": name,
                                 "value": float(values.mean()), "ci_low": lo, "ci_high": hi,
                                 "n_points": int(len(sub)), "n_sessions": int(len(counts))})
    return rows


def pool_ceiling(df: pd.DataFrame, segments: Iterable[str] = SEGMENTS) -> list[dict[str, Any]]:
    """Share of targets that are in the scored pool at all, per system and segment (upper bound of every HitRate)."""
    rows = []
    for system, d in df.groupby("system", sort=True):
        for segment in segments:
            sub = d[segment_mask(d, segment)]
            if not sub.empty:
                rows.append({"system": system, "segment": segment, "n_points": int(len(sub)),
                             "in_pool_share": float((sub["target_rank"] > 0).mean())})
    return rows


def coverage(top10_by_system: Mapping[str, Iterable[Sequence[int]]], catalog_size: int) -> dict[str, dict[str, float]]:
    """Catalog coverage: distinct items appearing in any Top-10 / items in product_stats."""
    out = {}
    for system, lists in top10_by_system.items():
        seen: set[int] = set()
        for items in lists:
            seen.update(int(i) for i in items)
        out[system] = {"distinct_items": len(seen), "catalog_size": catalog_size,
                       "coverage": len(seen) / catalog_size if catalog_size else float("nan")}
    return out


def cold_user_stats(total_sessions: int, cold_sessions: int, total_points: int, cold_points: int) -> dict[str, Any]:
    """Cold users (in November, not October-warm) are reported as coverage counts only (no metrics: no personal candidates)."""
    return {"sessions_total": total_sessions, "sessions_cold": cold_sessions,
            "share_cold_sessions": cold_sessions / total_sessions if total_sessions else float("nan"),
            "points_total": total_points, "points_cold": cold_points,
            "note": "coverage statistics only; cold users have no October candidates, no metrics are computed for them"}
