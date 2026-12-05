import io
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from launchpad.obs.codes import AlertReason, ErrorCode, HoldCode, WarningCode
from launchpad.obs.logging import Logger, UnknownLogField
from launchpad.obs.metrics import MetricLabelError, Metrics

COR = "cor_" + "a" * 26
RUN = "run_" + "b" * 26


def mk(strict: bool = False) -> tuple[Logger, io.StringIO]:
    buf = io.StringIO()
    lg = Logger(
        service="cli", mode="test", build_id="b1", tenants={"birch"}, correlation_id=COR,
        now=lambda: datetime(2026, 1, 5, 9, 0, 0, 123, tzinfo=UTC), stream=buf, strict=strict,
    )  # fmt: skip
    return lg, buf


def last(buf: io.StringIO) -> dict[str, object]:
    return json.loads(buf.getvalue().splitlines()[-1])  # type: ignore[no-any-return]


def test_required_fields() -> None:
    lg, buf = mk()
    lg.log("stage.start", tenant="birch", run_id=RUN)
    rec = last(buf)
    assert rec == {
        "ts": "2026-01-05T09:00:00.000123Z", "level": "info", "event": "stage.start",
        "service": "cli", "mode": "test", "build_id": "b1", "correlation_id": COR,
        "tenant": "birch", "run_id": RUN,
    }  # fmt: skip


def test_unknown_field_dropped_and_counted() -> None:
    lg, buf = mk()
    lg.log("stage.start", hcp_id="h1")
    assert "hcp_id" not in last(buf)
    assert lg.fields_dropped == 1


def test_unknown_field_raises_in_strict() -> None:
    lg, _ = mk(strict=True)
    with pytest.raises(UnknownLogField):
        lg.log("stage.start", hcp_id="h1")


def test_invalid_values_replaced() -> None:
    lg, buf = mk()
    lg.log("stage.end", run_id="run_bad", tenant="nope", outcome="weird", rows_read="3")
    rec = last(buf)
    assert [rec[k] for k in ("run_id", "tenant", "outcome", "rows_read")] == ["<invalid>"] * 4


def test_err_class_never_text() -> None:
    lg, buf = mk()
    lg.log("stage.end", err_class=ValueError("secret cell"))
    assert last(buf)["err_class"] == "ValueError"
    assert "secret" not in buf.getvalue()


def test_unknown_event_rejected() -> None:
    lg, _ = mk()
    with pytest.raises(ValueError):
        lg.log("free.text")


def test_scrubber() -> None:
    lg, buf = mk()
    jwt = "eyJhbGciOiJIUzI1NiJ9.abc_def.sig-1"
    lg.log("stage.end", err_class=f"Bearer x {jwt}")  # invalid -> replaced, nothing to scrub
    assert lg.scrubber_hits == 0
    for s in (jwt, "Bearer x", "AKIA" + "A" * 16, "fixture-abc", "X-Amz-Signature=deadbeef"):
        before = lg.scrubber_hits
        lg._emit("stage.end", "info", {"note": s}, None)  # noqa: SLF001
        assert lg.scrubber_hits == before + 1
        assert last(buf)["note"] == "[REDACTED]"


def test_metrics_emit_and_file(tmp_path: Path) -> None:
    lg, buf = mk()
    p = tmp_path / "m.jsonl"
    Metrics(lg, p).emit("fdl_holds_total", "counter", 1, tenant="birch", reason="MISSING_PACKAGE")
    rec = last(buf)
    assert rec["event"] == "metric" and rec["labels"] == {"tenant": "birch", "reason": "MISSING_PACKAGE"}
    assert json.loads(p.read_text())["name"] == "fdl_holds_total"


@pytest.mark.parametrize("label", ["hcp_id", "run_id", "correlation_id"])
def test_forbidden_labels(label: str) -> None:
    lg, _ = mk()
    with pytest.raises(MetricLabelError):
        Metrics(lg).emit("fdl_holds_total", "counter", 1, **{label: "x"})


def test_bad_metric_name_tenant_value() -> None:
    m = Metrics(mk()[0])
    with pytest.raises(MetricLabelError):
        m.emit("fdl_made_up", "counter", 1)
    with pytest.raises(MetricLabelError):
        m.emit("fdl_holds_total", "counter", 1, tenant="other")
    with pytest.raises(MetricLabelError):
        m.emit("fdl_holds_total", "counter", 1, reason="has space")


def test_code_values() -> None:
    assert [c.value for c in HoldCode] == [
        "MISSING_PACKAGE", "CONTRACT_HEADER", "CAPTURE_INCOMPLETE", "DQ_RECONCILIATION",
        "STALE_CANDIDATE", "PUBLISH_DEPENDENCY", "CHECKSUM_MISMATCH", "IDENTITY_UNMATCHED",
    ]  # fmt: skip
    assert [c.value for c in WarningCode] == ["CONTRACT_ADDITIVE_COLUMN"]
    assert [c.value for c in AlertReason] == [
        "DELIVERY_MISSED", "SCHEDULE_GAP", "DISPATCH_FAILED", "OPERATIONAL_FAILURE",
    ]  # fmt: skip
    assert [c.value for c in ErrorCode] == [
        "TRANSIENT_EXHAUSTED", "WORKER_LOST", "WAREHOUSE_ABORT", "COMMIT_AMBIGUOUS",
        "SANDBOX_ACCESS_EXPIRED",
    ]  # fmt: skip
