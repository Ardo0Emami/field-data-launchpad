"""Bounded package discovery (design 02 section 6). Synthetic inputs only."""

import csv
import re
from collections import Counter
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from launchpad.config.model import TenantConfig
from launchpad.contracts.csv_rules import FILES, resolve_header

_INT = re.compile(r"-?[0-9]+")
_DEC = re.compile(r"-?[0-9]+(\.[0-9]+)?")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_TYPES = ("int", "decimal", "date", "timestamp", "bool", "string")
_KEY: dict[str, Any] = {"int": int, "decimal": Decimal, "date": str, "timestamp": datetime.fromisoformat}


def _fits(t: str, v: str) -> bool:
    if t == "int":
        return bool(_INT.fullmatch(v))
    if t == "decimal":
        return bool(_DEC.fullmatch(v))
    if t == "bool":
        return v.lower() in ("true", "false")
    if t in ("date", "timestamp"):
        if t == "date" and not _DATE.fullmatch(v):
            return False
        try:
            (datetime.fromisoformat if t == "timestamp" else _KEY["date"])(v)
            return t == "timestamp" or datetime.strptime(v, "%Y-%m-%d") is not None
        except ValueError:
            return False
    return True


def _sniff(first_line: str) -> str:
    return ";" if first_line.count(";") > first_line.count(",") else ","


def _columns(header: list[str], recs: list[list[str]]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for i, name in enumerate(header):
        vals = [r[i] if i < len(r) else "" for r in recs]
        filled = [v for v in vals if v != ""]
        otype = next((t for t in _TYPES if all(_fits(t, v) for v in filled)), "string") if filled else "empty"
        col: dict[str, Any] = {
            "name": name,
            "observed_type": otype,
            "nulls": len(vals) - len(filled),
            "distinct": len(set(filled)),
        }
        if col["distinct"] <= 20:
            top = sorted(Counter(filled).items(), key=lambda kv: (-kv[1], kv[0]))[:10]
            col["distribution"] = [{"value": v[:40], "count": c} for v, c in top]
        if otype in _KEY:
            col["min"] = min(filled, key=_KEY[otype])[:40]
            col["max"] = max(filled, key=_KEY[otype])[:40]
        out.append(col)
    return out


def discover_package(
    directory: Path | str,
    delimiter: str | None = None,
    config: TenantConfig | None = None,
    max_records: int = 100_000,
) -> dict[str, Any]:
    paths = sorted(Path(directory).glob("*.csv"))  # raises OSError when unreadable
    if delimiter is None:
        with paths[0].open(encoding="utf-8", errors="replace", newline="") as fh:
            delimiter = _sniff(fh.readline()) if paths else ","
    files: list[dict[str, Any]] = []
    warnings: list[str] = []
    for p in paths:
        header: list[str] = []
        recs: list[list[str]] = []
        try:
            with p.open(encoding="utf-8", newline="") as fh:
                rd = csv.reader(fh, delimiter=delimiter, strict=True)
                header = next(rd, [])
                for rec in rd:
                    if len(recs) >= max_records:
                        warnings.append(f"file {p.name}: stopped after {max_records} records")
                        break
                    recs.append(rec)
        except (UnicodeDecodeError, csv.Error) as e:
            warnings.append(f"file {p.name}: unreadable ({type(e).__name__})")
        entry: dict[str, Any] = {
            "name": p.name,
            "bytes": p.stat().st_size,
            "rows": len(recs),
            "duplicate_rows": len(recs) - len({tuple(r) for r in recs}),
            "headers": header,
            "columns": _columns(header, recs),
        }
        if config is not None and p.stem in FILES:
            al = config.files.aliases.get(p.stem, {})
            res = resolve_header(p.stem, header, al, config.files.additive_columns.get(p.stem, []))
            wire = {v: k for k, v in al.items()}  # report missing columns by their wire name
            entry["missing_headers"] = [wire.get(c, c) for c in res.missing]
            entry["unknown_headers"] = res.unknown
            warnings += [f"file {p.name}: header has unknown column {u!r}" for u in res.unknown]
            warnings += [f"file {p.name}: header is missing column {m!r}" for m in entry["missing_headers"]]
        files.append(entry)
    return {"delimiter": delimiter, "files": files, "warnings": warnings}
