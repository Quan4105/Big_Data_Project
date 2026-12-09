#!/usr/bin/env python3
"""Plots for P7 (B5 rate vs latency / throughput, B7 late events), generated from the result JSON files only.

    python scripts/plot_bench.py            # writes evidence/benchmarks/b5/rate-vs-latency.png and b7/late-events.png

Nothing is typed in: every point is a field of a valid result file (`summary.*_median`, `*_min`, `*_max` over the three 60 s windows,
`summary.late_*`). Bars / whiskers are the min-max over the windows of one run (windows are not independent repetitions, D-32).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

import matplotlib  # noqa: E402

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from adaptive_recommender.bench import harness  # noqa: E402

BENCH = ROOT / "evidence" / "benchmarks"


def newest(docs: list[dict], key) -> list[dict]:
    latest: dict = {}
    for d in docs:
        k = key(d)
        if k not in latest or d["started_at"] > latest[k]["started_at"]:
            latest[k] = d
    return list(latest.values())


def load(bench: str) -> list[dict]:
    out = []
    for p in sorted((BENCH / bench).glob("2*.json")):
        d = json.loads(p.read_text(encoding="utf-8"))
        if not harness.validate_result(d):
            out.append(d)
    return out


def plot_b5() -> Path | None:
    docs = [d for d in load("b5") if d.get("series") == "sweep"]
    docs = sorted(newest(docs, lambda d: d["factor"]["value"]), key=lambda d: float(d["factor"]["value"]))
    if not docs:
        return None
    rates = [float(d["factor"]["value"]) for d in docs]
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.2))
    for key, label, color in (("latency_p95_ms", "p95", "#1f77b4"), ("latency_p99_ms", "p99", "#d62728"), ("latency_p50_ms", "p50", "#2ca02c")):
        med = [d["summary"].get(f"{key}_median") for d in docs]
        lo = [m - d["summary"].get(f"{key}_min") for m, d in zip(med, docs)]
        hi = [d["summary"].get(f"{key}_max") - m for m, d in zip(med, docs)]
        a1.errorbar(rates, [m / 1000 for m in med], yerr=[[x / 1000 for x in lo], [x / 1000 for x in hi]], marker="o", label=label, color=color, capsize=3)
    for d, r in zip(docs, rates):
        if d["summary"].get("saturated"):
            a1.axvline(r, color="gray", ls=":", lw=1)
    a1.set(xlabel="target producer rate (events/s)", ylabel="event -> state latency (s)", title="B5: latency vs rate (median of 3 windows, bars = min-max)", xscale="log")
    a1.legend()
    a1.grid(alpha=0.3)
    prod = [d["summary"].get("produced_rows_per_s_median") for d in docs]
    cons = [d["summary"].get("input_rows_per_s_median") for d in docs]
    cap = [d["summary"].get("processed_rows_per_s_median") for d in docs]
    a2.plot(rates, prod, marker="o", label="produced (producer)", color="#7f7f7f")
    a2.plot(rates, cons, marker="s", label="consumed (rows / window)", color="#1f77b4")
    a2.plot(rates, cap, marker="^", label="stream capacity (rows / busy time)", color="#ff7f0e")
    a2.set(xlabel="target producer rate (events/s)", ylabel="rows/s", title="B5: throughput (no point saturated)", xscale="log", yscale="log")
    a2.legend(fontsize=8)
    a2.grid(alpha=0.3)
    fig.tight_layout()
    out = BENCH / "b5" / "rate-vs-latency.png"
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return out


def plot_b7() -> Path | None:
    docs = sorted(newest(load("b7"), lambda d: d["factor"]["value"]), key=lambda d: float(d["factor"]["value"]))
    if not docs:
        return None
    labels = [f"{int(d['factor']['value'])} min" for d in docs]
    inj = [d["summary"].get("late_injected") or 0 for d in docs]
    dropped = [d["summary"].get("late_dropped") or 0 for d in docs]
    acc = [d["summary"].get("late_accepted") or 0 for d in docs]
    fig, ax = plt.subplots(figsize=(6.5, 4))
    x = range(len(docs))
    ax.bar([i - 0.27 for i in x], inj, 0.27, label="injected (manifest)", color="#7f7f7f")
    ax.bar(list(x), dropped, 0.27, label="dropped (Spark counter)", color="#d62728")
    ax.bar([i + 0.27 for i in x], acc, 0.27, label="accepted (state event_count)", color="#2ca02c")
    ax.set(xticks=list(x), xticklabels=labels, xlabel="watermark delay", ylabel="late events (late-by 7 min)", title="B7: late events by watermark")
    ax.legend(fontsize=8)
    fig.tight_layout()
    out = BENCH / "b7" / "late-events.png"
    fig.savefig(out, dpi=130)
    plt.close(fig)
    return out


if __name__ == "__main__":
    for fn in (plot_b5, plot_b7):
        p = fn()
        print(f"{fn.__name__}: {p if p else 'no valid result files'}")
