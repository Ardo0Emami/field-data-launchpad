from typing import Any

import pytest
from botocore.exceptions import ClientError

from launchpad.doctor import Check, check_conditional_write, exit_code, render_table, run_checks
from launchpad.storage import S3ObjectStore


class FakeS3:
    """Keeps objects in memory; enforces If-None-Match only when enforce is set."""

    def __init__(self, enforce: bool) -> None:
        self.enforce = enforce
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kw: Any) -> None:
        k = (kw["Bucket"], kw["Key"])
        if self.enforce and kw.get("IfNoneMatch") == "*" and k in self.objects:
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed"}, "ResponseMetadata": {"HTTPStatusCode": 412}},
                "PutObject",
            )
        self.objects[k] = kw["Body"]

    def get_object(self, Bucket: str, Key: str) -> dict[str, Any]:  # noqa: N803
        import io

        return {"Body": io.BytesIO(self.objects[(Bucket, Key)])}


def test_412_present_passes() -> None:
    assert "412" in check_conditional_write(S3ObjectStore(FakeS3(enforce=True)))


def test_412_missing_fails() -> None:
    with pytest.raises(Exception, match="created/created"):
        check_conditional_write(S3ObjectStore(FakeS3(enforce=False)))


def test_exit_code_mapping() -> None:
    assert exit_code([Check("a", "PASS"), Check("b", "SKIP")]) == 0
    assert exit_code([Check("a", "PASS"), Check("b", "FAIL", "x")]) == 4


def test_quick_skips_and_output_has_no_secrets() -> None:
    secret = "fixture-s3cr3t-value"
    env = {
        "LAUNCHPAD_MODE": "test",
        "LP_PG_MIGRATOR_PASSWORD": secret,
        "PGHOST": "127.0.0.1",
        "PGPORT": "1",
        "LP_S3_ACCESS_KEY": "fixture-key",
        "LP_S3_SECRET_KEY": secret,
        "LP_S3_ENDPOINT_URL": "http://127.0.0.1:1",
    }
    rows = run_checks(env, quick=True)
    by = {r.name: r for r in rows}
    assert by["mode guards"].status == "PASS"
    assert by["postgres"].status == "FAIL"
    assert by["conditional write"].status == "SKIP"
    assert secret not in render_table(rows)
    assert exit_code(rows) == 4
