"""P5-T3: StreamingQueryListener that appends one JSON line per micro-batch to
``data/generated/metrics/stream_progress/<run_id>.jsonl`` (input/processed rows per second, batch duration, watermark,
state-store size and dropped rows, Kafka end offsets per partition).

``summarize_progress`` is a pure function over the progress JSON so it is unit-tested without Spark.
"""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

PROGRESS_DIR = Path("data/generated/metrics/stream_progress")


def summarize_progress(progress: dict[str, Any], run_id: str) -> dict[str, Any]:
    """The fields the reviewer and the benchmarks read from one ``StreamingQueryProgress`` JSON object."""
    ops = progress.get("stateOperators") or []

    def total(key: str) -> int:
        return int(sum(int(op.get(key) or 0) for op in ops))

    end_offsets: dict[str, Any] = {}
    for source in progress.get("sources") or []:
        end = source.get("endOffset")
        if isinstance(end, str):
            try:
                end = json.loads(end)
            except ValueError:
                end = None
        if isinstance(end, dict):
            end_offsets.update(end)
    return {
        "run_id": run_id,
        "logged_at": datetime.now(timezone.utc).isoformat(),
        "timestamp": progress.get("timestamp"),
        "name": progress.get("name"),
        "batchId": progress.get("batchId"),
        "numInputRows": progress.get("numInputRows"),
        "inputRowsPerSecond": progress.get("inputRowsPerSecond"),
        "processedRowsPerSecond": progress.get("processedRowsPerSecond"),
        "batchDurationMs": (progress.get("durationMs") or {}).get("triggerExecution"),
        "durationMs": progress.get("durationMs"),  # addBatch, commitOffsets, latestOffset, queryPlanning, walCommit, ...
        "watermark": (progress.get("eventTime") or {}).get("watermark"),
        "stateRowsTotal": total("numRowsTotal"),
        "stateRowsUpdated": total("numRowsUpdated"),
        "stateRowsDroppedByWatermark": total("numRowsDroppedByWatermark"),
        "stateMemoryBytes": total("memoryUsedBytes"),
        "endOffsets": end_offsets,
    }


def make_listener(path: Path | str, run_id: str):
    """Build the listener lazily so importing this module does not need pyspark."""
    from pyspark.sql.streaming import StreamingQueryListener

    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    lock = threading.Lock()

    class ProgressJsonlListener(StreamingQueryListener):
        def onQueryStarted(self, event: Any) -> None:  # noqa: N802 - Spark API
            pass

        def onQueryProgress(self, event: Any) -> None:  # noqa: N802
            try:
                line = json.dumps(summarize_progress(json.loads(event.progress.json), run_id))
                with lock, out.open("a", encoding="utf-8") as f:
                    f.write(line + "\n")
            except Exception as exc:  # noqa: BLE001 - diagnostics must never break the query
                print(f"Notice: progress listener failed: {exc}")

        def onQueryIdle(self, event: Any) -> None:  # noqa: N802
            pass

        def onQueryTerminated(self, event: Any) -> None:  # noqa: N802
            pass

    return ProgressJsonlListener()


def watermark_drops_since(path: Path | str, since: datetime, query: str = "session_intent_replay") -> dict[str, Any]:
    """Rows dropped as late by ``query`` (``stateRowsDroppedByWatermark`` summed over its progress lines) since ``since``
    (P5A-C4: a replay with several workers can drift apart in event time and lose events this way)."""
    dropped, batches, last_watermark = 0, 0, None
    for line in read_progress(path):
        if line.get("name") != query:
            continue
        logged = datetime.fromisoformat(str(line["logged_at"]))
        if logged < since:
            continue
        batches += 1
        dropped += int(line.get("stateRowsDroppedByWatermark") or 0)
        last_watermark = line.get("watermark") or last_watermark
    return {"query": query, "progress_file": str(path), "batches": batches, "rows_dropped_by_watermark": dropped,
            "last_watermark": last_watermark}


def read_progress(path: Path | str) -> list[dict[str, Any]]:
    p = Path(path)
    if not p.is_file():
        return []
    return [json.loads(line) for line in p.read_text(encoding="utf-8").splitlines() if line.strip()]
