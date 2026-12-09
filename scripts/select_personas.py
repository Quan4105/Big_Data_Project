"""P12.6: pick the demo personas from the pinned runs (deterministic, read-only) and record the choice.

Persona 1 is fixed: ``251924925`` (the recorded demo steps 1-8 use it, P5-T9 ``scripts/pick_persona.py``). Four more users
come from ``gold.user_profiles`` of the pinned Gold run (October data), with these filters:

* ``favorite_category_key`` is a readable ``category_code`` (not ``cid:<id>``);
* at least ``--min-events`` (10) October events (``total_events``);
* the user has ALS candidates in ``gold.als_candidates`` of the pinned ALS run AND at least one row in Cassandra
  ``ecommerce.recommendation_candidates`` (the seeded rows carry ``model_run_id = null``: the column was added after the
  seed, so the link to the ALS run comes from the Iceberg table);
* the favourite category's top-level group (first segment, e.g. ``computers``) differs from every persona already chosen.

Groups are taken in order of the number of qualifying users (most first, ties by name); inside a group the smallest
``user_id`` with candidates wins. No randomness, so every run picks the same users. Reads Iceberg with vectorization
disabled and Cassandra read-only. Writes ``config/demo_personas.json`` and ``evidence/commands/select-personas-<UTC>.txt``.

    python scripts/select_personas.py [--gold-run-id 20261130T085535Z] [--als-run-id 20261130T122844Z]   # in spark-runner
    python scripts/select_personas.py --verify-api http://localhost:8000 --evidence <file>                 # on the host
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

PERSONAS_PATH = Path("config/demo_personas.json")
EVIDENCE_DIR = Path("evidence/commands")
FIXED_PERSONA = "251924925"
EXTRA_PERSONAS = 4
CANDIDATES_PER_GROUP = 40  # users checked in Cassandra per group (smallest ids first) before giving up on that group


def top_level(category_key: str) -> str:
    return category_key.split(".")[0]


def label_of(category_key: str) -> str:
    """Readable label: ``appliances.kitchen.hob`` -> ``kitchen hob`` (3+ segments: the last two),
    ``electronics.smartphone`` -> ``smartphone`` (otherwise the last one)."""
    parts = [p.replace("_", " ") for p in category_key.split(".") if p]
    return " ".join(parts[-2:]) if len(parts) >= 3 else (parts[-1] if parts else category_key)


def select(args: argparse.Namespace) -> int:
    from adaptive_recommender.batch import lake
    from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings
    from cassandra.cluster import Cluster

    settings = Settings.from_env()
    tables = lake.LakeTables(settings.lake_catalog)
    profiles = tables.gold("user_profiles")
    als = tables.gold("als_candidates")
    filters = [f"p.run_id = '{args.gold_run_id}'", "p.favorite_category_key IS NOT NULL",
               "p.favorite_category_key NOT LIKE 'cid:%'", f"p.total_events >= {args.min_events}"]
    query = (f"SELECT p.user_id, p.favorite_category_key, p.favorite_brand, p.total_events, p.sessions FROM {profiles} p "
             f"LEFT SEMI JOIN (SELECT DISTINCT user_id FROM {als} WHERE run_id = '{args.als_run_id}') a "
             f"ON p.user_id = a.user_id WHERE {' AND '.join(filters)}")
    spark = lake.build_lake_spark("select-personas", settings,
                                  extra_conf={"spark.sql.iceberg.vectorization.enabled": "false"})
    try:
        rows = [r.asDict() for r in spark.sql(query).collect()]
        fixed = spark.sql(f"SELECT user_id, favorite_category_key, favorite_brand, total_events, sessions FROM {profiles} "
                          f"WHERE run_id = '{args.gold_run_id}' AND user_id = '{FIXED_PERSONA}'").collect()
    finally:
        spark.stop()
    if not fixed:
        print(f"persona {FIXED_PERSONA} not found in {profiles} run {args.gold_run_id}")
        return 1

    by_group: dict[str, list[dict]] = {}
    for r in rows:
        by_group.setdefault(top_level(r["favorite_category_key"]), []).append(r)
    group_order = sorted(by_group, key=lambda g: (-len(by_group[g]), g))

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    session = cluster.connect(LAKE_KEYSPACE)
    stmt = session.prepare("SELECT rank FROM recommendation_candidates WHERE user_id = ?")

    def candidates(user_id: str) -> int:
        return sum(1 for _ in session.execute(stmt, (user_id,)))

    try:
        chosen = [dict(fixed[0].asDict(), candidates=candidates(FIXED_PERSONA), rule="fixed: the recorded demo persona")]
        used_groups = {top_level(chosen[0]["favorite_category_key"])}
        checked: list[str] = []
        for group in group_order:
            if len(chosen) == 1 + EXTRA_PERSONAS:
                break
            if group in used_groups:
                continue
            for r in sorted(by_group[group], key=lambda x: x["user_id"])[:CANDIDATES_PER_GROUP]:
                n = candidates(r["user_id"])
                checked.append(f"{group}:{r['user_id']}:{n}")
                if n > 0:
                    chosen.append(dict(r, candidates=n, rule=f"smallest user_id of group '{group}' with candidates"))
                    used_groups.add(group)
                    break
    finally:
        cluster.shutdown()

    personas = [{"user_id": c["user_id"], "label": f"{c['user_id']} · {label_of(c['favorite_category_key'])}",
                 "favorite_category_key": c["favorite_category_key"], "favorite_brand": c["favorite_brand"],
                 "october_events": c["total_events"], "sessions": c["sessions"], "als_candidates": c["candidates"],
                 "rule": c["rule"]} for c in chosen]
    personas.append({"user_id": "anonymous", "label": "anonymous · Cold start", "favorite_category_key": None,
                     "rule": "no ALS candidates: fallback route"})
    doc = {"gold_run_id": args.gold_run_id, "als_run_id": args.als_run_id, "keyspace": LAKE_KEYSPACE,
           "selected_at": datetime.now(timezone.utc).isoformat(), "personas": personas}
    PERSONAS_PATH.parent.mkdir(parents=True, exist_ok=True)
    PERSONAS_PATH.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    evidence = EVIDENCE_DIR / f"select-personas-{stamp}.txt"
    lines = ["# P12.6 persona selection (scripts/select_personas.py, read-only)", "",
             f"gold run: {args.gold_run_id}   als run: {args.als_run_id}   keyspace: {LAKE_KEYSPACE}", "",
             "## Query (Spark SQL, Iceberg vectorization disabled)", query, "",
             "## Filters",
             f"- favourite category is a readable category_code (NOT LIKE 'cid:%'); total_events >= {args.min_events} (October)",
             f"- user in {als} run {args.als_run_id} (semi join) and >= 1 row in {LAKE_KEYSPACE}.recommendation_candidates "
             "(seeded rows have model_run_id = null, so the run link comes from Iceberg)",
             "- one persona per top-level group of the favourite category; groups ordered by qualifying users (desc), "
             "then name; inside a group the smallest user_id with candidates",
             f"- persona 1 fixed: {FIXED_PERSONA}", "",
             f"## Qualifying users: {len(rows)}; per group (top 12)",
             *[f"- {g}: {len(by_group[g])}" for g in group_order[:12]], "",
             "## Cassandra checks (group:user_id:candidates)", ", ".join(checked), "",
             "## Result (config/demo_personas.json)", json.dumps(doc, indent=2, ensure_ascii=False), ""]
    evidence.write_text("\n".join(lines), encoding="utf-8")
    print("\n".join(lines))
    print(f"recorded: {PERSONAS_PATH} and {evidence}")
    return 0 if len(chosen) == 1 + EXTRA_PERSONAS else 1


def verify(api: str, evidence: Path) -> int:
    doc = json.loads(PERSONAS_PATH.read_text(encoding="utf-8"))
    out = ["", f"## API verification ({datetime.now(timezone.utc).isoformat()}, {api}/recommendations/<id>?limit=5)"]
    tops, ok = {}, True
    for p in doc["personas"]:
        with urllib.request.urlopen(f"{api}/recommendations/{p['user_id']}?limit=5", timeout=15) as r:
            body = json.loads(r.read())
        top5 = [f"{x['product_id']} {x.get('category_code') or x.get('category_key')}" for x in body["recommendations"]]
        tops[p["user_id"]] = tuple(x["product_id"] for x in body["recommendations"])
        expect = "global_popular" if p["user_id"] == "anonymous" else "known_user"
        ok &= body["route"] == expect
        out.append(f"- {p['label']}: route {body['route']} (expected {expect}); top 5: " + "; ".join(top5))
    warm = [v for k, v in tops.items() if k != "anonymous"]
    distinct = len(set(warm)) == len(warm)
    ok &= distinct
    out.append(f"- top 5 differ between the {len(warm)} dataset personas: {distinct}")
    out.append(f"- verification: {'PASSED' if ok else 'FAILED'}")
    with evidence.open("a", encoding="utf-8") as f:
        f.write("\n".join(out) + "\n")
    print("\n".join(out))
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--gold-run-id", default="20261130T085535Z")
    p.add_argument("--als-run-id", default="20261130T122844Z")
    p.add_argument("--min-events", type=int, default=10)
    p.add_argument("--verify-api", help="check every persona against a running API instead of selecting")
    p.add_argument("--evidence", help="evidence file to append the API check to (with --verify-api)")
    args = p.parse_args(argv)
    if args.verify_api:
        if not args.evidence:
            sys.exit("--verify-api needs --evidence")
        return verify(args.verify_api.rstrip("/"), Path(args.evidence))
    return select(args)


if __name__ == "__main__":
    raise SystemExit(main())
