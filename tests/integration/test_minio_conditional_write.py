import hashlib
import secrets
from collections.abc import Mapping

import pytest
from botocore.exceptions import ClientError

from launchpad.doctor import run_checks
from launchpad.storage import ObjectConflict, S3ObjectStore

pytestmark = pytest.mark.integration

DATA = b"conditional write"
SHA = hashlib.sha256(DATA).hexdigest()


@pytest.fixture
def store(test_env: Mapping[str, str]) -> S3ObjectStore:
    return S3ObjectStore.from_env(test_env)


def test_second_conditional_put_returns_412(store: S3ObjectStore) -> None:
    name = f"_it/{secrets.token_hex(8)}"
    store.client.put_object(Bucket="fdl-landing", Key=name, Body=DATA, IfNoneMatch="*")
    with pytest.raises(ClientError) as exc:
        store.client.put_object(Bucket="fdl-landing", Key=name, Body=DATA, IfNoneMatch="*")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 412


def test_put_if_absent_created_exists_conflict(store: S3ObjectStore) -> None:
    key = f"fdl-landing/_it/{secrets.token_hex(8)}"
    assert store.put_if_absent(key, DATA, SHA) == "created"
    assert store.put_if_absent(key, DATA, SHA) == "exists"
    other = b"different bytes"
    with pytest.raises(ObjectConflict):
        store.put_if_absent(key, other, hashlib.sha256(other).hexdigest())


def test_doctor_all_pass(test_env: Mapping[str, str]) -> None:
    rows = run_checks(test_env, quick=False)
    assert [(r.name, r.status) for r in rows] == [
        ("mode guards", "PASS"),
        ("postgres", "PASS"),
        ("buckets", "PASS"),
        ("conditional write", "PASS"),
    ]
