"""CSV contract rules (design 02 section 2, 04 sections 1.3 and 1.4). Stdlib only."""

from __future__ import annotations

import csv
import io
import re
from collections.abc import Collection, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from enum import StrEnum
from typing import Any, NamedTuple

MAX_BYTES = 10 * 1024 * 1024
STATUS_VALUES = frozenset({"ALLOW", "DENY", "UNKNOWN"})


class Col(NamedTuple):
    name: str
    kind: str  # ID, SAFE_ID, CODE (vocab only), ENUM (vocab only), DATE, MONDAY, TS, INT32
    nullable: bool = False


FILES: dict[str, tuple[Col, ...]] = {
    "identity": (
        Col("id_namespace", "SAFE_ID"),
        Col("external_hcp_id", "ID"),
        Col("hcp_id", "ID"),
        Col("valid_from", "TS"),
        Col("valid_to", "TS", True),
    ),
    "territory": (
        Col("hcp_id", "ID"),
        Col("brand", "CODE"),
        Col("territory", "CODE"),
        Col("valid_from", "TS"),
        Col("valid_to", "TS", True),
    ),
    "eligibility": (
        Col("hcp_id", "ID"),
        Col("brand", "CODE"),
        Col("channel", "CODE"),
        Col("status", "ENUM"),
        Col("valid_from", "TS"),
        Col("valid_to", "TS", True),
    ),
    "rx_weekly": (
        Col("external_hcp_id", "ID"),
        Col("brand", "CODE"),
        Col("week_start", "MONDAY"),
        Col("rx_count", "INT32"),
    ),
}

# Overlap/uniqueness keys per file (04 section 1.3 rule 4).
INTERVAL_KEYS = {
    "identity": ("id_namespace", "external_hcp_id"),
    "territory": ("hcp_id", "brand"),
    "eligibility": ("hcp_id", "brand", "channel"),
}
RX_KEY = ("external_hcp_id", "brand", "week_start")


class DetailCode(StrEnum):
    OBJECT_MISSING = "OBJECT_MISSING"
    OBJECT_CHECKSUM = "OBJECT_CHECKSUM"
    FILE_LIMIT = "FILE_LIMIT"
    FILE_ENCODING = "FILE_ENCODING"
    HEADER_MISSING_COLUMN = "HEADER_MISSING_COLUMN"
    HEADER_UNKNOWN_COLUMN = "HEADER_UNKNOWN_COLUMN"
    HEADER_DUPLICATE = "HEADER_DUPLICATE"
    ROW_BLANK_REQUIRED = "ROW_BLANK_REQUIRED"
    ROW_BAD_TYPE = "ROW_BAD_TYPE"
    ROW_BAD_INTERVAL = "ROW_BAD_INTERVAL"
    INTERVAL_OVERLAP = "INTERVAL_OVERLAP"
    DUPLICATE_KEY = "DUPLICATE_KEY"
    VOCAB_UNKNOWN = "VOCAB_UNKNOWN"
    RX_CANONICAL_COLLISION = "RX_CANONICAL_COLLISION"
    ADDITIVE_COLUMN = "ADDITIVE_COLUMN"


class IncidentCode(StrEnum):
    CONTRACT_HEADER = "CONTRACT_HEADER"
    DQ_RECONCILIATION = "DQ_RECONCILIATION"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    MISSING_PACKAGE = "MISSING_PACKAGE"
    CONTRACT_ADDITIVE_COLUMN = "CONTRACT_ADDITIVE_COLUMN"  # warning only; the one warning that alerts (D1)


_D, _I = DetailCode, IncidentCode
INCIDENT_CODE: dict[DetailCode, IncidentCode] = {
    _D.OBJECT_MISSING: _I.MISSING_PACKAGE,
    _D.OBJECT_CHECKSUM: _I.CHECKSUM_MISMATCH,
    _D.FILE_LIMIT: _I.CONTRACT_HEADER,
    _D.FILE_ENCODING: _I.CONTRACT_HEADER,
    _D.HEADER_MISSING_COLUMN: _I.CONTRACT_HEADER,
    _D.HEADER_UNKNOWN_COLUMN: _I.CONTRACT_HEADER,
    _D.HEADER_DUPLICATE: _I.CONTRACT_HEADER,
    _D.ROW_BLANK_REQUIRED: _I.DQ_RECONCILIATION,
    _D.ROW_BAD_TYPE: _I.DQ_RECONCILIATION,
    _D.ROW_BAD_INTERVAL: _I.DQ_RECONCILIATION,
    _D.INTERVAL_OVERLAP: _I.DQ_RECONCILIATION,
    _D.DUPLICATE_KEY: _I.DQ_RECONCILIATION,
    _D.VOCAB_UNKNOWN: _I.DQ_RECONCILIATION,
    _D.RX_CANONICAL_COLLISION: _I.DQ_RECONCILIATION,
    _D.ADDITIVE_COLUMN: _I.CONTRACT_ADDITIVE_COLUMN,
}


class ContractError(Exception):
    def __init__(self, code: DetailCode) -> None:
        super().__init__(code.value)
        self.code = code


@dataclass(frozen=True)
class Violation:
    """Never carries a cell value; `column` is a header name or None."""

    code: DetailCode
    logical_name: str
    row_index: int | None = None
    column: str | None = None


@dataclass
class HeaderResult:
    logical_name: str
    mapping: dict[str, str] = field(default_factory=dict)  # wire -> canonical
    missing: list[str] = field(default_factory=list)
    unknown: list[str] = field(default_factory=list)
    duplicates: list[str] = field(default_factory=list)
    additive: list[str] = field(default_factory=list)

    @property
    def violations(self) -> list[Violation]:
        n = self.logical_name
        out = [Violation(DetailCode.HEADER_MISSING_COLUMN, n, None, c) for c in self.missing]
        out += [Violation(DetailCode.HEADER_UNKNOWN_COLUMN, n, None, c) for c in self.unknown]
        out += [Violation(DetailCode.HEADER_DUPLICATE, n, None, c) for c in self.duplicates]
        if self.additive:
            out.append(Violation(DetailCode.ADDITIVE_COLUMN, n, None, ",".join(self.additive)))
        return out

    @property
    def ok(self) -> bool:
        return not (self.missing or self.unknown or self.duplicates)


@dataclass
class ParseResult:
    rows: list[dict[str, Any]]  # canonical -> value, plus "row_index" (1-based)
    violations: list[Violation]


def _reader(data: bytes, delimiter: str) -> Iterator[list[str]]:
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise ContractError(DetailCode.FILE_ENCODING) from None
    if text.startswith("﻿"):
        raise ContractError(DetailCode.FILE_ENCODING)
    return csv.reader(io.StringIO(text, newline=""), delimiter=delimiter, strict=True)


def count_logical_records(data: bytes, delimiter: str) -> int:
    n = 0
    try:
        for _ in _reader(data, delimiter):
            n += 1
    except csv.Error:
        raise ContractError(DetailCode.ROW_BAD_TYPE) from None
    return max(n - 1, 0)


def resolve_header(
    logical_name: str,
    header: Sequence[str],
    aliases: Mapping[str, str],
    additive: Collection[str],
) -> HeaderResult:
    """`aliases` is wire -> canonical for this file; a canonical name with an alias is not itself accepted."""
    canonical = [c.name for c in FILES[logical_name]]
    aliased = set(aliases.values())
    accepted = {**{c: c for c in canonical if c not in aliased}, **aliases}
    res = HeaderResult(logical_name)
    seen: set[str] = set()
    targets: set[str] = set()
    for h in header:
        if h in seen:
            if h not in res.duplicates:
                res.duplicates.append(h)
            continue
        seen.add(h)
        if h in accepted:
            res.mapping[h] = accepted[h]
            targets.add(accepted[h])
        elif h in additive:
            res.additive.append(h)
        else:
            res.unknown.append(h)
    res.missing = [c for c in canonical if c not in targets]
    return res


_OPEN = datetime.max.replace(tzinfo=UTC)
_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
_SAFE_ID = re.compile(r"[A-Za-z][A-Za-z0-9_]{0,63}")
_INT32 = re.compile(r"0|[1-9][0-9]{0,9}")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_TS = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})"
)


def _convert(kind: str, v: str) -> Any:
    """Typed value, or raise ValueError."""
    if kind == "ID":
        if not _ID.fullmatch(v):
            raise ValueError
        return v
    if kind == "SAFE_ID":
        if not _SAFE_ID.fullmatch(v):
            raise ValueError
        return v
    if kind in ("CODE", "ENUM"):
        return v
    if kind == "INT32":
        if not _INT32.fullmatch(v) or int(v) > 2147483647:
            raise ValueError
        return int(v)
    if kind in ("DATE", "MONDAY"):
        if not _DATE.fullmatch(v):
            raise ValueError
        d = date.fromisoformat(v)
        if kind == "MONDAY" and d.weekday() != 0:
            raise ValueError
        return d
    if not _TS.fullmatch(v):
        raise ValueError
    dt = datetime.fromisoformat(v)
    return dt.astimezone(UTC)


def _row_violations(
    name: str,
    idx: int,
    rec: Sequence[str],
    header: Sequence[str],
    res: HeaderResult,
    vocab: Mapping[str, Collection[str]],
) -> tuple[dict[str, Any] | None, list[Violation]]:
    cells = {res.mapping[h]: v for h, v in zip(header, rec, strict=True) if h in res.mapping}
    row: dict[str, Any] = {"row_index": idx}
    bad: list[Violation] = []
    for col in FILES[name]:
        v = cells[col.name]
        if v == "":
            if col.nullable:
                row[col.name] = None
            else:
                bad.append(Violation(DetailCode.ROW_BLANK_REQUIRED, name, idx, col.name))
            continue
        try:
            row[col.name] = _convert(col.kind, v)
        except ValueError:
            bad.append(Violation(DetailCode.ROW_BAD_TYPE, name, idx, col.name))
            continue
        if col.name in vocab and v not in vocab[col.name]:
            bad.append(Violation(DetailCode.VOCAB_UNKNOWN, name, idx, col.name))
    f, t = row.get("valid_from"), row.get("valid_to")
    if f is not None and t is not None and not f < t:
        bad.append(Violation(DetailCode.ROW_BAD_INTERVAL, name, idx, "valid_to"))
    return (None if bad else row), bad


def _set_checks(name: str, rows: list[dict[str, Any]]) -> list[Violation]:
    out: list[Violation] = []
    if name == "rx_weekly":
        seen: set[tuple[Any, ...]] = set()
        for r in rows:
            k = tuple(r[c] for c in RX_KEY)
            if k in seen:
                out.append(Violation(DetailCode.DUPLICATE_KEY, name, r["row_index"], None))
            seen.add(k)
        return out
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for r in rows:
        groups.setdefault(tuple(r[c] for c in INTERVAL_KEYS[name]), []).append(r)
    for g in groups.values():
        g.sort(key=lambda r: (r["valid_from"], r["valid_to"] or _OPEN))
        end: datetime | None = None
        for r in g:
            if end is not None and r["valid_from"] < end:
                out.append(Violation(DetailCode.INTERVAL_OVERLAP, name, r["row_index"], "valid_from"))
            end = max(end or r["valid_from"], r["valid_to"] or _OPEN)
    return sorted(out, key=lambda v: v.row_index or 0)


def parse_rows(
    logical_name: str,
    data: bytes,
    delimiter: str,
    aliases: Mapping[str, str],
    additive: Collection[str],
    vocab: Mapping[str, Collection[str]],
    row_cap: int,
    max_bytes: int = MAX_BYTES,
) -> ParseResult:
    if len(data) > max_bytes:
        raise ContractError(DetailCode.FILE_LIMIT)
    vocab = {"status": STATUS_VALUES, **vocab}
    reader = _reader(data, delimiter)
    header = next(reader, None)
    if header is None:  # zero-byte file; a header-only file is valid (0 rows)
        raise ContractError(DetailCode.OBJECT_MISSING)
    res = resolve_header(logical_name, header, aliases, additive)
    violations = res.violations
    if not res.ok:
        return ParseResult([], violations)
    rows: list[dict[str, Any]] = []
    idx = 0
    try:
        for rec in reader:
            idx += 1
            if idx > row_cap:
                raise ContractError(DetailCode.FILE_LIMIT)
            if len(rec) != len(header):
                violations.append(Violation(DetailCode.ROW_BAD_TYPE, logical_name, idx, None))
                continue
            row, bad = _row_violations(logical_name, idx, rec, header, res, vocab)
            violations += bad
            if row is not None:
                rows.append(row)
    except csv.Error:
        violations.append(Violation(DetailCode.ROW_BAD_TYPE, logical_name, idx + 1, None))
        return ParseResult(rows, violations)
    violations += _set_checks(logical_name, rows)
    return ParseResult(rows, violations)
