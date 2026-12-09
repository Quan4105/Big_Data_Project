"""Pure helpers for the raw-dataset evidence (Plan 2 P2-T2/P2-T3). Standard library only."""

from __future__ import annotations

import re
from typing import Any, Iterable, Mapping

_SHA_LINE = re.compile(r"^HDFS_SHA256 ([0-9a-f]{64}) (\S+)\s*$")
_STAT_LINE = re.compile(r"^(\d+) (\d+) (\d+) (\S+)\s*$")
_FSCK_FILE = re.compile(r"^(/\S+) (\d+) bytes, replicated: replication=(\d+), (\d+) block\(s\)")
_FSCK_BLOCK = re.compile(r"^(\d+)\. \S+ len=(\d+) Live_repl=(\d+)")


def parse_hdfs_put_output(text: str) -> dict[str, Any]:
    """Extract sha256, size/replication/blocksize and fsck block counts from the hdfs-put log."""
    sha: dict[str, str] = {}
    stat: dict[str, dict[str, int]] = {}
    fsck: dict[str, dict[str, Any]] = {}
    current = None
    healthy = None
    for raw in text.splitlines():
        line = raw.strip()
        m = _SHA_LINE.match(line)
        if m:
            sha[m.group(2)] = m.group(1)
            continue
        m = _STAT_LINE.match(line)
        if m:
            stat[m.group(4)] = {"bytes": int(m.group(1)), "replication": int(m.group(2)),
                                "blocksize": int(m.group(3))}
            continue
        m = _FSCK_FILE.match(line)
        if m:
            current = m.group(1).rsplit("/", 1)[-1]
            fsck[current] = {"bytes": int(m.group(2)), "replication": int(m.group(3)),
                             "blocks": int(m.group(4)), "live_repl": []}
            continue
        m = _FSCK_BLOCK.match(line)
        if m and current:
            fsck[current]["live_repl"].append(int(m.group(3)))
            continue
        if line.startswith("The filesystem under path"):
            healthy = "HEALTHY" in line
    return {"sha256": sha, "stat": stat, "fsck": fsck, "fsck_healthy": healthy}


def compare_checksums(raw_files: Iterable[Mapping[str, Any]], parsed: Mapping[str, Any],
                      replication: int = 1) -> list[dict[str, Any]]:
    """One row per raw file: local vs HDFS sha256 and bytes, replication and block checks."""
    rows = []
    for f in raw_files:
        name = f["name"]
        hdfs_sha = parsed["sha256"].get(name)
        st = parsed["stat"].get(name, {})
        fk = parsed["fsck"].get(name, {})
        rows.append({
            "name": name,
            "local_sha256": f["sha256"],
            "hdfs_sha256": hdfs_sha,
            "sha256_match": hdfs_sha == f["sha256"],
            "local_bytes": f["bytes"],
            "hdfs_bytes": st.get("bytes"),
            "bytes_match": st.get("bytes") == f["bytes"],
            "replication": st.get("replication"),
            "replication_ok": st.get("replication") == replication,
            "blocks": fk.get("blocks"),
            "all_blocks_live": bool(fk.get("live_repl")) and all(r >= replication for r in fk["live_repl"]),
        })
    return rows


def ratio(part: int | float | None, whole: int | float | None, digits: int = 6) -> float | None:
    """``part / whole`` rounded; None when the denominator is zero or missing."""
    if part is None or not whole:
        return None
    return round(part / whole, digits)


def overlap(a_count: int, b_count: int, both: int) -> dict[str, Any]:
    """Overlap block for two sets A (October) and B (November)."""
    union = a_count + b_count - both
    return {
        "oct": a_count,
        "nov": b_count,
        "both": both,
        "union": union,
        "share_of_oct": ratio(both, a_count),
        "share_of_nov": ratio(both, b_count),
        "jaccard": ratio(both, union),
    }


def sample_sizes(bucket_rows: Iterable[Mapping[str, Any]], samples: Mapping[str, range]) -> dict[str, dict[str, int]]:
    """Sum users/events of D-12 buckets per sample (e.g. S1 = range(0, 1), S10 = range(0, 10))."""
    rows = list(bucket_rows)
    out = {}
    for name, buckets in samples.items():
        chosen = [r for r in rows if r["bucket"] in buckets]
        out[name] = {"users": sum(int(r["users"]) for r in chosen), "events": sum(int(r["events"]) for r in chosen)}
    return out
