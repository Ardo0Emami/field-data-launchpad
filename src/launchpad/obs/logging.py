"""Structured JSON logger with allowlisted, typed fields (design 07 sections 2 and 3.1)."""

import json
import re
import sys
from collections.abc import Callable
from datetime import date, datetime
from typing import Any, TextIO

from launchpad.obs.codes import AlertReason, ErrorCode, HoldCode, WarningCode

INVALID = "<invalid>"

# Later tasks extend this by editing the set.
EVENTS = frozenset(
    {
        "stage.start",
        "stage.end",
        "retry.scheduled",
        "hold.recorded",
        "alert.emitted",
        "alert.suppressed",
        "activation.committed",
        "activation.ambiguous",
        "http.request",
        "metric",
    }
)

LEVELS = frozenset({"debug", "info", "warn", "error"})
SERVICES = frozenset({"cli", "airflow", "api", "scorer", "mock-crm"})
MODES = frozenset({"demo", "test", "prod"})

_ID_BODY = "[a-z2-7]{26}"
_ID_RE = {p: re.compile(rf"^{p}_{_ID_BODY}$") for p in ("run", "att", "cap", "wrk", "rel", "cor", "op")}
CORRELATION_RE = _ID_RE["cor"]

_INCIDENT_CODES = frozenset(str(c) for e in (HoldCode, WarningCode, AlertReason, ErrorCode) for c in e)
_NAME = re.compile(r"^[A-Za-z0-9_.:/-]{1,64}$")
_ENUMS: dict[str, frozenset[str]] = {
    "source": frozenset(
        ["package", "capture", "normalize", "warehouse", "gate", "export", "activate", "api", "scorer"]
    ),
    "outcome": frozenset({"ok", "hold", "error", "retry", "skipped"}),
    "retry_reason": frozenset({"http_429", "http_5xx", "timeout", "conn"}),
    "incident_code": _INCIDENT_CODES,
}
_PATTERNS = {
    "package_id": re.compile(r"^[0-9a-f]{64}$"),
    "page_token_fp": re.compile(r"^[0-9a-f]{8}$"),
    "route": re.compile(r"^/[A-Za-z0-9_./{}-]{0,127}$"),
    "stage": _NAME,
    "cause": re.compile(r"^[A-Za-z0-9_]{1,64}$"),
    "detail_code": re.compile(r"^[A-Z0-9_]{1,64}$"),
}
_IDS = {"run_id": "run", "attempt_id": "att", "capture_id": "cap", "release_id": "rel"}
_INTS = frozenset({"rows_read", "rows_held", "rows_matched", "retry_n", "http_status", "generation"})
_NUMS = frozenset({"duration_ms", "dpu_seconds", "estimated_units"})

ALLOWED_FIELDS = frozenset(
    {"tenant", "week_start", "err_class"} | set(_ENUMS) | set(_PATTERNS) | set(_IDS) | _INTS | _NUMS
)

# Exact backstop patterns from design 07 section 2 item 6.
_SCRUB = re.compile(
    r"eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"|Bearer\s+\S+|AKIA[0-9A-Z]{16}|fixture-\S+|X-Amz-Signature=\S+"
)


class UnknownLogField(Exception):  # noqa: N818
    pass


class Logger:
    def __init__(
        self,
        *,
        service: str,
        mode: str,
        build_id: str,
        now: Callable[[], datetime],
        tenants: frozenset[str] | set[str],
        correlation_id: str | None = None,
        stream: TextIO | None = None,
        strict: bool = False,
    ) -> None:
        self.service, self.mode, self.build_id = service, mode, build_id
        self.tenants = frozenset(tenants)
        self.correlation_id = correlation_id
        self.strict = strict
        self.fields_dropped = 0
        self.scrubber_hits = 0
        self._now = now
        self._stream = stream
        self.last_line = ""

    def _valid(self, key: str, v: Any) -> Any:
        ok: bool
        if key == "tenant":
            ok = v in self.tenants
        elif key in _IDS:
            ok = isinstance(v, str) and bool(_ID_RE[_IDS[key]].match(v))
        elif key in _ENUMS:
            ok = v in _ENUMS[key]
        elif key in _PATTERNS:
            ok = isinstance(v, str) and bool(_PATTERNS[key].match(v))
        elif key in _INTS:
            ok = isinstance(v, int) and not isinstance(v, bool)
        elif key in _NUMS:
            ok = isinstance(v, int | float) and not isinstance(v, bool)
        elif key == "week_start":
            if isinstance(v, date) and not isinstance(v, datetime):
                return v.isoformat()
            ok = isinstance(v, str) and bool(re.match(r"^\d{4}-\d{2}-\d{2}$", v))
        else:  # err_class: class name only, never exception text
            if isinstance(v, BaseException):
                v = type(v).__name__
            ok = isinstance(v, str) and bool(re.match(r"^[A-Za-z_][A-Za-z0-9_]{0,99}$", v))
        return v if ok else INVALID

    def _scrub(self, v: Any) -> Any:
        if isinstance(v, str):
            out, n = _SCRUB.subn("[REDACTED]", v)
            self.scrubber_hits += n
            return out
        if isinstance(v, dict):
            return {k: self._scrub(x) for k, x in v.items()}
        return v

    def _emit(self, event: str, level: str, fields: dict[str, Any], correlation_id: str | None) -> str:
        if event not in EVENTS:
            raise ValueError(f"unknown log event: {event!r}")
        cor = correlation_id or self.correlation_id
        rec: dict[str, Any] = {
            "ts": self._now().strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "level": level if level in LEVELS else INVALID,
            "event": event,
            "service": self.service if self.service in SERVICES else INVALID,
            "mode": self.mode if self.mode in MODES else INVALID,
            "build_id": self.build_id,
            "correlation_id": cor if cor and CORRELATION_RE.match(cor) else INVALID,
            **fields,
        }
        line = json.dumps(self._scrub(rec), separators=(",", ":"))
        print(line, file=self._stream or sys.stdout, flush=True)
        self.last_line = line
        return line

    def log(
        self,
        event: str,
        level: str = "info",
        *,
        correlation_id: str | None = None,
        **fields: Any,
    ) -> str:
        clean: dict[str, Any] = {}
        for k, v in fields.items():
            if k in ALLOWED_FIELDS:
                clean[k] = self._valid(k, v)
            elif self.strict:
                raise UnknownLogField(k)
            else:
                self.fields_dropped += 1
        return self._emit(event, level, clean, correlation_id)
