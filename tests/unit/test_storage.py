import hashlib
from collections.abc import Iterator
from typing import Any

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from launchpad.storage import ChecksumMismatch, ObjectConflict, S3ObjectStore

DATA = b"hello field data"
SHA = hashlib.sha256(DATA).hexdigest()
KEY = "fdl-landing/a/b.csv"


@pytest.fixture
def client() -> Iterator[Any]:
    with mock_aws():
        c = boto3.client("s3", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y")
        c.create_bucket(Bucket="fdl-landing")
        yield c


def _err(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": "m"}}, "PutObject")


def test_create_then_exists(client: Any) -> None:
    s = S3ObjectStore(client)
    assert s.head(KEY) is None
    assert s.put_if_absent(KEY, DATA, SHA) == "created"
    assert s.put_if_absent(KEY, DATA, SHA) == "exists"
    assert s.head(KEY) == len(DATA)
    assert s.get(KEY) == DATA
    s.verify(KEY, SHA)


def test_conflict_on_different_content(client: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    s = S3ObjectStore(client)
    s.put_if_absent(KEY, DATA, SHA)

    def precondition_failed(**kw: Any) -> None:
        raise _err("PreconditionFailed")

    monkeypatch.setattr(client, "put_object", precondition_failed)
    other = b"other"
    with pytest.raises(ObjectConflict):
        s.put_if_absent(KEY, other, hashlib.sha256(other).hexdigest())
    assert s.put_if_absent(KEY, DATA, SHA) == "exists"


def test_409_retried_once(client: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    real = client.put_object
    calls = []

    def flaky(**kw: Any) -> Any:
        calls.append(1)
        if len(calls) == 1:
            raise _err("ConditionalRequestConflict")
        return real(**kw)

    monkeypatch.setattr(client, "put_object", flaky)
    assert S3ObjectStore(client).put_if_absent(KEY, DATA, SHA) == "created"
    assert len(calls) == 2

    def always(**kw: Any) -> None:
        raise _err("409")

    monkeypatch.setattr(client, "put_object", always)
    with pytest.raises(ClientError):
        S3ObjectStore(client).put_if_absent("fdl-landing/z", DATA, SHA)


def test_bad_sha_rejected_before_write(client: Any) -> None:
    s = S3ObjectStore(client)
    with pytest.raises(ChecksumMismatch):
        s.put_if_absent(KEY, DATA, "0" * 64)
    assert s.head(KEY) is None


def test_verify_mismatch(client: Any) -> None:
    s = S3ObjectStore(client)
    s.put_if_absent(KEY, DATA, SHA)
    with pytest.raises(ChecksumMismatch):
        s.verify(KEY, "0" * 64)


@pytest.mark.parametrize(
    "key",
    [
        "fdl-landing/../x",
        "fdl-landing//x",
        "fdl-landing/a//b",
        "/fdl-landing/x",
        "fdl-landing/a\\b",
        "fdl-landing/a\0b",
        "fdl-landing",
        "fdl-landing/",
        "other-bucket/x",
    ],
)
def test_invalid_keys(client: Any, key: str) -> None:
    s = S3ObjectStore(client)
    with pytest.raises(ValueError):
        s.get(key)
    with pytest.raises(ValueError):
        s.put_if_absent(key, DATA, SHA)


def test_from_env_optional_endpoint() -> None:
    env = {"LP_S3_ACCESS_KEY": "a", "LP_S3_SECRET_KEY": "b"}
    assert isinstance(S3ObjectStore.from_env(env), S3ObjectStore)
    env["LP_S3_ENDPOINT_URL"] = "http://minio:9000"
    s = S3ObjectStore.from_env(env)
    assert s._c.meta.endpoint_url == "http://minio:9000"
