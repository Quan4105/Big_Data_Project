#!/usr/bin/env python3
"""Checksum the raw REES46 CSVs (Plan 2 P2-T1). Standard library only; runs on the host.

    python scripts/checksum_raw.py                    # -> evidence/dataset/raw-files.json
    python scripts/checksum_raw.py --disk-only LABEL  # append free disk to evidence/dataset/disk-free.txt

For each file in ``data/raw/`` it records name, bytes, sha256 (read in 8 MiB chunks),
mtime (UTC), the header line and whether it equals the expected 9-column header.
The raw files are opened read-only and never modified. Exit code 1 if a file is
missing or a header differs.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common.provenance import collect_provenance  # noqa: E402

RAW_DIR = ROOT / "data" / "raw"
EXPECTED_FILES = ("2019-Oct.csv", "2019-Nov.csv")
EXPECTED_HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
EVIDENCE = ROOT / "evidence" / "dataset" / "raw-files.json"
DISK_EVIDENCE = ROOT / "evidence" / "dataset" / "disk-free.txt"
CHUNK = 8 * 1024 * 1024


def sha256_file(path: Path, chunk: int = CHUNK) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            block = fh.read(chunk)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


def read_header(path: Path) -> str:
    with path.open("rb") as fh:
        line = fh.readline(4096)
    return line.decode("utf-8", errors="replace").rstrip("\r\n")


def describe_file(path: Path) -> dict:
    stat = path.stat()
    header = read_header(path)
    return {
        "name": path.name,
        "bytes": stat.st_size,
        "sha256": sha256_file(path),
        "mtime_utc": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
        "header": header,
        "header_columns": len(header.split(",")),
        "header_ok": header == EXPECTED_HEADER,
    }


def disk_free(path: Path) -> dict:
    usage = shutil.disk_usage(path)
    return {"path": str(path.anchor or path), "free_bytes": usage.free, "free_gib": round(usage.free / 2**30, 1),
            "total_bytes": usage.total}


def record_disk(label: str) -> None:
    info = disk_free(ROOT)
    DISK_EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    with DISK_EVIDENCE.open("a", encoding="utf-8") as out:
        out.write(f"{datetime.now(timezone.utc).isoformat()}\t{label}\t{info['path']}\tfree_bytes={info['free_bytes']}"
                  f"\tfree_gib={info['free_gib']}\n")
    print(f"disk {label}: {info['free_gib']} GiB free on {info['path']} -> {DISK_EVIDENCE.relative_to(ROOT)}")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--output", type=Path, default=EVIDENCE)
    parser.add_argument("--disk-only", metavar="LABEL", help="only append the free disk space with this label")
    args = parser.parse_args(argv)

    if args.disk_only:
        record_disk(args.disk_only)
        return 0

    started = datetime.now(timezone.utc)
    files, problems = [], []
    for name in EXPECTED_FILES:
        path = args.raw_dir / name
        if not path.is_file():
            problems.append(f"missing {path}")
            continue
        print(f"hashing {path} ...", flush=True)
        info = describe_file(path)
        print(f"  bytes={info['bytes']} sha256={info['sha256']} header_ok={info['header_ok']}", flush=True)
        if not info["header_ok"]:
            problems.append(f"{name}: header {info['header']!r} != expected")
        files.append(info)

    result = {
        "generated_by": "scripts/checksum_raw.py",
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "runtime_seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 1),
        "expected_header": EXPECTED_HEADER,
        "files": files,
        "disk_free_at_run": disk_free(args.raw_dir),
        "problems": problems,
        "provenance": collect_provenance(ROOT),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"evidence: {args.output}")
    for p in problems:
        print(f"PROBLEM: {p}", file=sys.stderr)
    print("CHECKSUM OK" if not problems else "CHECKSUM FAILED")
    return 0 if not problems else 1


if __name__ == "__main__":
    raise SystemExit(main())
