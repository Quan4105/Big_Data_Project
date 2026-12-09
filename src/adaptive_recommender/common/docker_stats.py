"""Parse the ``docker stats`` snapshots written by ``scripts/tasks.py`` (stdlib only).

File format: header comment, then blocks ``## <iso time>`` followed by the table output of
``docker stats --no-stream --format "table {{.Name}}\\t{{.CPUPerc}}\\t{{.MemUsage}}\\t{{.MemPerc}}"``.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

_UNITS = {"b": 1, "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3, "tib": 1024 ** 4,
          "kb": 1000, "mb": 1000 ** 2, "gb": 1000 ** 3, "tb": 1000 ** 4}


def parse_bytes(text: str) -> int:
    m = re.fullmatch(r"\s*([0-9.]+)\s*([A-Za-z]+)\s*", text)
    if not m:
        raise ValueError(f"cannot parse memory value {text!r}")
    unit = m.group(2).lower()
    if unit not in _UNITS:
        raise ValueError(f"unknown unit in {text!r}")
    return int(float(m.group(1)) * _UNITS[unit])


def parse_samples(text: str) -> list[dict[str, Any]]:
    """Return ``[{"at": iso, "containers": {name: mem_bytes}}]`` in file order."""
    samples: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for line in text.splitlines():
        if line.startswith("## "):
            current = {"at": line[3:].strip(), "containers": {}}
            samples.append(current)
            continue
        if current is None or not line.strip() or line.startswith(("NAME", "#")):
            continue
        parts = [p for p in re.split(r"\t+|\s{2,}", line.strip()) if p]
        if len(parts) < 3 or "/" not in parts[2]:
            continue
        try:
            current["containers"][parts[0]] = parse_bytes(parts[2].split("/")[0])
        except ValueError:
            continue
    return samples


def peaks(samples: list[dict[str, Any]], job_container: str | None = None) -> dict[str, Any]:
    """Per-container peak and the highest simultaneous total, in GiB (3 decimals)."""
    gib = 1024 ** 3
    per: dict[str, int] = {}
    best_total, best_at = 0, None
    for s in samples:
        for name, v in s["containers"].items():
            per[name] = max(per.get(name, 0), v)
        total = sum(s["containers"].values())
        if total > best_total:
            best_total, best_at = total, s["at"]
    out = {"samples": len(samples), "peak_gib": {k: round(v / gib, 3) for k, v in sorted(per.items())},
           "max_simultaneous_total_gib": round(best_total / gib, 3), "max_total_at": best_at}
    if job_container is not None:
        out["job_container_peak_gib"] = round(per.get(job_container, 0) / gib, 3)
    return out


def peaks_from_file(path: str | Path, job_container: str | None = None) -> dict[str, Any]:
    p = Path(path)
    if not p.is_file():
        return {"samples": 0, "error": f"{p} missing"}
    return peaks(parse_samples(p.read_text(encoding="utf-8", errors="replace")), job_container)
