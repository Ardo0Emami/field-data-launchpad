"""Metrics emitted as `metric` log lines (design 07 section 3.2)."""

import re
from pathlib import Path
from typing import Any

from launchpad.obs.logging import Logger

METRIC_NAMES = frozenset(
    {
        "fdl_stage_duration_seconds",
        "fdl_rows_total",
        "fdl_retries_total",
        "fdl_readiness",
        "fdl_delivery_delay_seconds",
        "fdl_sla_breach_total",
        "fdl_holds_total",
        "fdl_activations_total",
        "fdl_alerts_total",
        "fdl_glue_runtime_seconds",
        "fdl_estimated_compute_units_total",
        "fdl_api_request_duration_seconds",
        "fdl_log_fields_dropped_total",
        "fdl_log_scrubber_hits_total",
        "fdl_scorer_errors_total",
    }
)
TYPES = frozenset({"counter", "gauge", "histogram"})
LABEL_KEYS = frozenset(
    {
        "tenant", "stage", "source", "outcome", "reason", "retry_reason", "runner",
        "unit", "route", "status_class", "service", "disposition", "input",
    }
)  # fmt: skip
_VALUE = re.compile(r"^[A-Za-z0-9_.:/-]{1,64}$")


class MetricLabelError(Exception):
    pass


class Metrics:
    def __init__(self, logger: Logger, path: Path | None = None) -> None:
        self._log = logger
        self._path = path

    def emit(self, name: str, type: str, value: float, **labels: str) -> None:  # noqa: A002
        if name not in METRIC_NAMES:
            raise MetricLabelError(f"unknown metric name: {name!r}")
        if type not in TYPES:
            raise MetricLabelError(f"unknown metric type: {type!r}")
        if isinstance(value, bool) or not isinstance(value, int | float):
            raise MetricLabelError("metric value must be numeric")
        for k, v in labels.items():
            if k not in LABEL_KEYS:
                raise MetricLabelError(f"label key not allowed: {k!r}")
            ok = v in self._log.tenants if k == "tenant" else isinstance(v, str) and bool(_VALUE.match(v))
            if not ok:
                raise MetricLabelError(f"invalid value for label {k!r}")
        payload: dict[str, Any] = {"name": name, "type": type, "value": value, "labels": labels}
        line = self._log._emit("metric", "info", payload, None)  # noqa: SLF001
        if self._path is not None:
            with self._path.open("a", encoding="utf-8", newline="\n") as f:
                f.write(line + "\n")
