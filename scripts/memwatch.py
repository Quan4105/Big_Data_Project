#!/usr/bin/env python3
"""Host free memory sampler for manual sessions (P12 demo): one JSON line every N s until the stop file exists.

    python scripts/memwatch.py --out evidence/commands/memwatch-<id>.jsonl [--interval 10] [--stop data/generated/memwatch.stop]
    python scripts/memwatch.py --summary evidence/commands/memwatch-<id>.jsonl     # before / min / after
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--out")
    p.add_argument("--interval", type=float, default=10.0)
    p.add_argument("--stop", default="data/generated/memwatch.stop")
    p.add_argument("--summary")
    a = p.parse_args()
    if a.summary:
        rows = [json.loads(l) for l in Path(a.summary).read_text(encoding="utf-8").splitlines() if l.strip()]
        vals = [r["mb"] for r in rows if r["mb"] is not None]
        print(json.dumps({"samples": len(rows), "before": vals[0], "min": min(vals), "after": vals[-1], "first": rows[0]["t"], "last": rows[-1]["t"]}))
        return 0
    stop = Path(a.stop)
    stop.unlink(missing_ok=True)
    out = Path(a.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    while not stop.exists():
        mb = T.host_free_memory_mb()
        with out.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"t": datetime.now(timezone.utc).isoformat(), "mb": mb}) + "\n")
        if mb is not None and mb < 1000:
            print(f"LOW MEMORY: {mb} MB", flush=True)
        time.sleep(a.interval)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
