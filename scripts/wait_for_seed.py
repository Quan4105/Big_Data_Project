"""Exit 0 once Cassandra answers and the seeded serving tables have rows (used as an initContainer of the API pods, P9).

The API chooses its repository at start-up (Cassandra when healthy, else the Parquet fallback), so it must not start before the seed Job has run.
"""

import os
import sys
import time

from cassandra.cluster import Cluster

host, port = os.environ.get("CASSANDRA_HOST", "cassandra"), int(os.environ.get("CASSANDRA_PORT", "9042"))
keyspace = os.environ.get("CASSANDRA_KEYSPACE", "ecommerce_fixture")
deadline = time.monotonic() + float(os.environ.get("WAIT_SECONDS", "900"))
while time.monotonic() < deadline:
    try:
        cluster = Cluster([host], port=port, connect_timeout=5.0)
        session = cluster.connect(keyspace)
        n = session.execute("SELECT product_id FROM product_stats LIMIT 1").one()
        m = session.execute("SELECT user_id FROM recommendation_candidates LIMIT 1").one()
        cluster.shutdown()
        if n and m:
            print("seeded data present")
            sys.exit(0)
    except Exception as exc:  # noqa: BLE001 - Cassandra not up yet / schema not applied yet
        print(f"waiting: {type(exc).__name__}", flush=True)
    time.sleep(5)
print("timeout waiting for the seed")
sys.exit(1)
