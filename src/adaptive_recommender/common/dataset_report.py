"""Markdown tables generated from the profile JSON (Plan 2 P2-T3/P2-T4). Standard library only.

Used by ``batch/profile_dataset.py`` (stdout summary) and ``scripts/render_dataset_md.py``
(``docs/dataset.md``). Numbers are never typed by hand: every cell comes from the JSON.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence

MONTH_LABEL = {"10": "2019-10 (October)", "11": "2019-11 (November)"}


def fmt(value: Any) -> str:
    if value is None:
        return "–"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, float):
        if value == int(value):
            return f"{int(value):,}"
        return f"{value:,.2f}" if abs(value) >= 100 else f"{value:.4g}"
    return str(value)


def pct(value: float | None, digits: int = 2) -> str:
    return "–" if value is None else f"{value * 100:.{digits}f}%"


def table(header: Sequence[str], rows: Iterable[Sequence[Any]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    for row in rows:
        lines.append("| " + " | ".join(str(c) for c in row) + " |")
    return "\n".join(lines)


def _months(result: Mapping[str, Any]) -> list[tuple[str, Mapping[str, Any]]]:
    return sorted(result["months"].items())


def overview_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    header = ["Metric", *(MONTH_LABEL.get(m, m) for m, _ in ms)]
    spec = [
        ("Rows", lambda r: fmt(r["rows"])),
        ("event_time min (UTC)", lambda r: fmt(r["event_time"]["min"])),
        ("event_time max (UTC)", lambda r: fmt(r["event_time"]["max"])),
        (f"event_time parse failures", lambda r: fmt(r["event_time"]["parse_failures"])),
        ("event_time without ` UTC` suffix", lambda r: fmt(r["event_time"]["not_utc_suffix"])),
        ("Distinct users", lambda r: fmt(r["users"]["distinct"])),
        ("Distinct products", lambda r: fmt(r["products"]["distinct"])),
        ("Distinct category_id", lambda r: fmt(r["categories_brands"]["distinct_category_id"])),
        ("Distinct category_code", lambda r: fmt(r["categories_brands"]["distinct_category_code"])),
        ("Distinct category_key (D-05)", lambda r: fmt(r["categories_brands"]["distinct_category_key_d05"])),
        ("category_id with >1 category_code", lambda r: fmt(r["categories_brands"]["category_id_with_multiple_codes"])),
        ("Distinct brands", lambda r: fmt(r["categories_brands"]["distinct_brand"])),
        ("Distinct sessions", lambda r: f"{fmt(r['sessions']['distinct'])} ({r['sessions']['method'].split(' ')[0]})"),
        ("Sessions with >1 user_id", lambda r: fmt(r["sessions"]["with_more_than_one_user_id"])),
        ("Exact-duplicate surplus rows (96-bit row fingerprint)", lambda r: fmt(r["duplicates"]["duplicate_surplus_rows"])),
        ("Duplicate groups (max copies)", lambda r: f"{fmt(r['duplicates']['duplicate_groups'])} "
                                                    f"({fmt(r['duplicates']['max_copies_of_one_row'])})"),
        ("price < 0", lambda r: fmt(r["price"]["negative"])),
        ("price == 0 (share)", lambda r: f"{fmt(r['price']['zero'])} ({pct(r['price']['zero_ratio'], 3)})"),
        ("price unparseable", lambda r: fmt(r["price"]["unparseable"])),
        ("price min / max", lambda r: f"{fmt(r['price']['min'])} / {fmt(r['price']['max'])}"),
        ("Non-numeric user_id / product_id / category_id",
         lambda r: " / ".join(fmt(r["id_shape"][f"{c}_non_numeric"]) for c in ("user_id", "product_id", "category_id"))),
        ("`remove_from_cart` present", lambda r: fmt(r["remove_from_cart_present"])),
    ]
    return table(header, ([name, *(f(r) for _, r in ms)] for name, f in spec))


def event_type_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    types = sorted({t for _, r in ms for t in r["event_type_counts"]},
                   key=lambda t: -sum(r["event_type_counts"].get(t, 0) for _, r in ms))
    if not any(t == "remove_from_cart" for t in types):
        types.append("remove_from_cart")
    header = ["event_type", *(f"{MONTH_LABEL.get(m, m)} rows (share)" for m, _ in ms)]
    rows = []
    for t in types:
        rows.append([f"`{t}`", *(f"{fmt(r['event_type_counts'].get(t, 0))} ({pct(r['event_type_ratios'].get(t, 0.0), 3)})"
                                 for _, r in ms)])
    return table(header, rows)


def null_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    cols = list(ms[0][1]["nulls"].keys())
    header = ["Column", *(f"{MONTH_LABEL.get(m, m)} nulls (ratio)" for m, _ in ms)]
    return table(header, ([f"`{c}`", *(f"{fmt(r['nulls'][c]['count'])} ({pct(r['nulls'][c]['ratio'], 3)})"
                                       for _, r in ms)] for c in cols))


def skew_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    rows = []
    for m, r in ms:
        for kind in ("users", "products"):
            q = r[kind]["events_per_key"]
            top = pct(r[kind].get("top10_share")) if kind == "products" else "–"
            rows.append([MONTH_LABEL.get(m, m), f"events per {kind[:-1]}", fmt(q["p50"]), fmt(q["p90"]), fmt(q["p99"]),
                         fmt(q["max"]), top])
    return table(["Month", "Distribution", "p50", "p90", "p99", "max", "top-10 products share"], rows)


def overlap_table(result: Mapping[str, Any]) -> str:
    ov = result.get("overlap_oct_nov")
    if not ov:
        return "_Overlap not computed (single-month run)._"
    labels = {"users": "users (`user_id`)", "products": "products (`product_id`)",
              "categories_id": "categories (`category_id`)", "categories_code": "categories (`category_code`)",
              "brands": "brands (`brand`)"}
    rows = [[labels[k], fmt(v["oct"]), fmt(v["nov"]), fmt(v["both"]), pct(v["share_of_oct"]), pct(v["share_of_nov"]),
             pct(v["jaccard"])] for k, v in ov.items() if k in labels]
    t = table(["Key", "October", "November", "Both", "Both / October", "Both / November", "Jaccard"], rows)
    w = ov["nov_events_from_oct_warm_users"]
    return (t + f"\n\nNovember events whose user also occurs in October (October-warm): {fmt(w['events'])} of "
                f"{fmt(w['nov_rows'])} = **{pct(w['share'])}**.")


def sample_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    rows = []
    for name in ("S1", "S10"):
        for m, r in ms:
            s = r["samples_d12"][name]
            rows.append([name, MONTH_LABEL.get(m, m), fmt(s["users"]), fmt(s["events"]), pct(s["event_share"])])
    return table(["Sample", "Month", "Users", "Events", "Share of month events"], rows)


def runtime_table(result: Mapping[str, Any]) -> str:
    ms = _months(result)
    groups = list(ms[0][1]["runtime_seconds"]["groups"].keys())
    rows = [[g, *(fmt(r["runtime_seconds"]["groups"].get(g)) for _, r in ms)] for g in groups]
    rows.append(["**month total**", *(fmt(r["runtime_seconds"]["total"]) for _, r in ms)])
    return table(["Aggregate group (s)", *(MONTH_LABEL.get(m, m) for m, _ in ms)], rows)


def profile_summary_markdown(result: Mapping[str, Any]) -> str:
    parts = [
        f"# REES46 profile `{result['run_id']}`",
        f"Inputs: {', '.join(f'`{p}`' for p in result['input_paths'].values())}; Spark {result.get('spark_version')}; "
        f"total runtime {fmt(result.get('runtime_seconds_total'))} s.",
        "## Overview", overview_table(result),
        "## Event types", event_type_table(result),
        "## Nulls", null_table(result),
        "## Skew", skew_table(result),
        "## October ∩ November", overlap_table(result),
        "## D-12 samples", sample_table(result),
        "## Runtime per aggregate group", runtime_table(result),
    ]
    return "\n\n".join(parts)
