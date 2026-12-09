"""Seed Cassandra tables with Gold ALS candidates and product statistics."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings


ALS_OVERRIDES_PATH = Path(__file__).resolve().parent.parent / "data" / "sample" / "fixture_als_overrides.json"


def load_als_overrides() -> dict[str, dict[str, float]]:
    """``{user_id: {product_id: als_score}}`` for the fixture (D-29); empty when the file is absent."""
    if not ALS_OVERRIDES_PATH.is_file():
        return {}
    import json

    return json.loads(ALS_OVERRIDES_PATH.read_text(encoding="utf-8")).get("als_scores", {})


def seed_cassandra(
    data_dir: Path | str | None = None,
    host: str | None = None,
    port: int | None = None,
    settings: Settings | None = None,
) -> dict:
    settings = settings or Settings.from_env()
    data_path = Path(data_dir if data_dir is not None else settings.data_dir)
    host = host or settings.cassandra_host
    port = port or settings.cassandra_port
    keyspace = settings.cassandra_keyspace
    if keyspace == LAKE_KEYSPACE:  # D-25: fixture data must never be written into the lake keyspace
        raise RuntimeError(f"refusing to seed fixture data into the lake keyspace '{LAKE_KEYSPACE}'; "
                           f"set CASSANDRA_KEYSPACE=ecommerce_fixture (tasks.py does this for e2e-fixture)")
    candidates_path = data_path / "gold" / "als_candidates"
    product_stats_path = data_path / "gold" / "product_stats"

    if not candidates_path.exists() or not product_stats_path.exists():
        raise FileNotFoundError(f"Gold artifacts missing in {data_path}. Run `make batch-sample` first.")

    try:
        from cassandra.cluster import Cluster
        from cassandra.query import BatchStatement
    except ImportError:
        raise RuntimeError("cassandra-driver is not installed. Run `pip install -e .`")

    try:
        cluster = Cluster([host], port=port, connect_timeout=5.0)
        session = cluster.connect()
    except Exception as exc:
        raise ConnectionError(f"Could not connect to Cassandra at {host}:{port}: {exc}") from exc

    # Ensure keyspace and schema tables exist
    init_cql_path = Path(__file__).resolve().parent.parent / "deploy" / "cassandra" / "init.cql"
    if init_cql_path.exists():
        cql_commands = [cmd.strip() for cmd in init_cql_path.read_text().split(";") if cmd.strip()]
        for cmd in cql_commands:
            session.execute(cmd)
    else:
        session.execute(
            """
            CREATE KEYSPACE IF NOT EXISTS ecommerce
              WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
            """
        )
    session.set_keyspace(keyspace)

    # Read data
    candidates_table = pq.read_table(str(candidates_path))
    products_table = pq.read_table(str(product_stats_path))

    now = datetime.now(timezone.utc)

    # 1. Seed recommendation candidates
    c_stmt = session.prepare(
        """
        INSERT INTO recommendation_candidates (user_id, rank, product_id, als_score, updated_at)
        VALUES (?, ?, ?, ?, ?)
        """
    )
    c_count = 0
    overrides = load_als_overrides()  # D-29: fixture-only ALS score overrides (data/sample/fixture_als_overrides.json)
    for r in candidates_table.to_pylist():
        session.execute(
            c_stmt,
            (
                str(r["user_id"]),
                int(r["rank"]),
                int(r["product_id"]),
                float(overrides.get(str(r["user_id"]), {}).get(str(int(r["product_id"])), r["als_score"])),
                now,
            ),
        )
        c_count += 1

    # 2. Seed product stats
    p_stmt = session.prepare(
        """
        INSERT INTO product_stats (product_id, category_code, brand, event_count, unique_users, average_price, popularity_score, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """
    )
    raw_products = products_table.to_pylist()
    max_events = max((int(r.get("event_count", 0)) for r in raw_products), default=1)
    max_events = max(max_events, 1)

    p_count = 0
    for r in raw_products:
        pid = int(r["product_id"])
        ev_count = int(r.get("event_count", 0))
        pop_score = round(ev_count / max_events, 4)
        avg_price = float(r["average_price"]) if r.get("average_price") is not None else None
        session.execute(
            p_stmt,
            (
                pid,
                r.get("category_code"),
                r.get("brand"),
                ev_count,
                int(r.get("unique_users", 0)),
                avg_price,
                pop_score,
                now,
            ),
        )
        p_count += 1

    cluster.shutdown()
    return {
        "status": "SUCCESS",
        "candidates_seeded": c_count,
        "products_seeded": p_count,
        "keyspace": keyspace,
        "host": host,
        "port": port,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description="Seed Cassandra with generated Gold artifacts")
    settings = Settings.from_env()
    parser.add_argument("--data-dir", default=Path(settings.data_dir), type=Path)
    parser.add_argument("--host", default=settings.cassandra_host, type=str)
    parser.add_argument("--port", default=settings.cassandra_port, type=int)
    args = parser.parse_args()

    try:
        res = seed_cassandra(args.data_dir, args.host, args.port, settings=settings)
        import json
        print(json.dumps(res, indent=2))
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
