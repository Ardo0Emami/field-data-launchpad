import hashlib
import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal

import psycopg
from botocore.exceptions import ClientError

from launchpad.settings import Settings, validate_mode_guards
from launchpad.storage import BUCKETS, S3ObjectStore

Status = Literal["PASS", "FAIL", "SKIP"]


@dataclass(frozen=True)
class Check:
    name: str
    status: Status
    reason: str = ""


class CheckFailed(Exception):  # noqa: N818
    """A check ran and the answer was wrong; the message is safe to print."""


def _why(e: Exception) -> str:
    # Never str(e): driver messages can carry connection details.
    if isinstance(e, CheckFailed):
        return str(e)
    if isinstance(e, ClientError):
        return f"ClientError {e.response.get('Error', {}).get('Code', '')}"
    return type(e).__name__


def _run(name: str, fn: Callable[[], str]) -> Check:
    try:
        return Check(name, "PASS", fn())
    except Exception as e:
        return Check(name, "FAIL", _why(e))


def check_mode(env: Mapping[str, str]) -> str:
    mode = Settings.from_env(env).mode
    validate_mode_guards(env, mode)
    return f"mode {mode}"


def check_postgres(env: Mapping[str, str]) -> str:
    with psycopg.connect(
        host=env.get("PGHOST", "postgres"),
        port=int(env.get("PGPORT", "5432")),
        dbname="launchpad",
        user="lp_migrator",
        password=env["LP_PG_MIGRATOR_PASSWORD"],
        connect_timeout=5,
    ) as conn:
        conn.execute("SELECT 1")
    return "lp_migrator connected to launchpad"


def check_buckets(store: S3ObjectStore) -> str:
    for bucket in sorted(BUCKETS):
        store.client.head_bucket(Bucket=bucket)
    return ", ".join(sorted(BUCKETS))


def check_conditional_write(store: S3ObjectStore) -> str:
    data = b"doctor"
    sha = hashlib.sha256(data).hexdigest()
    name = f"_doctor/{secrets.token_hex(8)}"
    key = f"fdl-landing/{name}"
    got = (store.put_if_absent(key, data, sha), store.put_if_absent(key, data, sha))
    if got != ("created", "exists"):
        raise CheckFailed(f"put_if_absent returned {got[0]}/{got[1]}")
    try:
        store.client.put_object(Bucket="fdl-landing", Key=name, Body=data, IfNoneMatch="*")
    except ClientError as e:
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 412 or e.response.get("Error", {}).get("Code") in ("412", "PreconditionFailed"):
            return "second If-None-Match PUT returned 412"
        raise
    raise CheckFailed("second If-None-Match PUT was accepted instead of returning 412")


def run_checks(env: Mapping[str, str], quick: bool) -> list[Check]:
    def store() -> S3ObjectStore:
        return S3ObjectStore.from_env(env)

    rows = [
        _run("mode guards", lambda: check_mode(env)),
        _run("postgres", lambda: check_postgres(env)),
        _run("buckets", lambda: check_buckets(store())),
    ]
    if quick:
        rows.append(Check("conditional write", "SKIP", "--quick"))
    else:
        rows.append(_run("conditional write", lambda: check_conditional_write(store())))
    return rows


def exit_code(rows: list[Check]) -> int:
    return 4 if any(r.status == "FAIL" for r in rows) else 0


def render_table(rows: list[Check]) -> str:
    width = max(len(r.name) for r in rows)
    return "\n".join(f"{r.name:<{width}}  {r.status:<4}  {r.reason}".rstrip() for r in rows)
