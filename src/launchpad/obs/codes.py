"""Incident code catalog (design 07 section 4, decision D1)."""

from enum import StrEnum


class HoldCode(StrEnum):
    MISSING_PACKAGE = "MISSING_PACKAGE"
    CONTRACT_HEADER = "CONTRACT_HEADER"
    CAPTURE_INCOMPLETE = "CAPTURE_INCOMPLETE"
    DQ_RECONCILIATION = "DQ_RECONCILIATION"
    STALE_CANDIDATE = "STALE_CANDIDATE"
    PUBLISH_DEPENDENCY = "PUBLISH_DEPENDENCY"
    CHECKSUM_MISMATCH = "CHECKSUM_MISMATCH"
    IDENTITY_UNMATCHED = "IDENTITY_UNMATCHED"


class WarningCode(StrEnum):
    CONTRACT_ADDITIVE_COLUMN = "CONTRACT_ADDITIVE_COLUMN"


class AlertReason(StrEnum):
    DELIVERY_MISSED = "DELIVERY_MISSED"
    SCHEDULE_GAP = "SCHEDULE_GAP"
    DISPATCH_FAILED = "DISPATCH_FAILED"
    OPERATIONAL_FAILURE = "OPERATIONAL_FAILURE"


class ErrorCode(StrEnum):
    TRANSIENT_EXHAUSTED = "TRANSIENT_EXHAUSTED"
    WORKER_LOST = "WORKER_LOST"
    WAREHOUSE_ABORT = "WAREHOUSE_ABORT"
    COMMIT_AMBIGUOUS = "COMMIT_AMBIGUOUS"
    SANDBOX_ACCESS_EXPIRED = "SANDBOX_ACCESS_EXPIRED"


# code -> (severity, owner, runbook anchor). Severity is the base value; the
# source-delay codes rise from medium to high after the deadline.
CODE_INFO: dict[str, tuple[str, str, str]] = {
    "MISSING_PACKAGE": ("medium", "customer-data-owner", "#rb-01-source-delay"),
    "CAPTURE_INCOMPLETE": ("medium", "platform-oncall", "#rb-01-source-delay"),
    "CONTRACT_HEADER": ("medium", "implementation-engineer", "#rb-02-header-drift"),
    "DQ_RECONCILIATION": ("high", "data-quality-owner", "#rb-06-dq-discrepancy"),
    "STALE_CANDIDATE": ("low", "operator", "#rb-09-commit-ambiguity"),
    "PUBLISH_DEPENDENCY": ("high", "platform-oncall", "#rb-08-partial-export"),
    "CHECKSUM_MISMATCH": ("high", "customer-data-owner", "#rb-03-checksum-mismatch"),
    "IDENTITY_UNMATCHED": ("medium", "implementation-engineer", "#rb-05-unmatched-identity"),
    "DELIVERY_MISSED": ("high", "platform-oncall", "#rb-01-source-delay"),
    "SCHEDULE_GAP": ("high", "platform-oncall", "#rb-01-source-delay"),
    "DISPATCH_FAILED": ("high", "platform-oncall", "#rb-01-source-delay"),
    "OPERATIONAL_FAILURE": ("high", "platform-oncall", "#rb-01-source-delay"),
}
