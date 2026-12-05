import hashlib
import random
import secrets
import shutil
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg
import pytest
from psycopg import sql

from launchpad.control import migrate

pytestmark = pytest.mark.integration

B32 = "abcdefghijklmnopqrstuvwxyz234567"
MONDAY = date(2026, 3, 2)
T0 = datetime(2026, 3, 9, 12, tzinfo=UTC)
Conn = psycopg.Connection[tuple[Any, ...]]


def _conninfo(env: dict[str, str], dbname: str) -> dict[str, Any]:
    return {
        "host": env["PGHOST"],
        "port": int(env["PGPORT"]),
        "dbname": dbname,
        "user": "lp_migrator",
        "password": env["LP_PG_MIGRATOR_PASSWORD"],
        "autocommit": True,
    }


@pytest.fixture(scope="module")
def scratch_db(test_env: dict[str, str]) -> Iterator[str]:
    name = f"lp_schema_{secrets.token_hex(4)}"
    with psycopg.connect(**_conninfo(test_env, "launchpad")) as admin:
        admin.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE template0 OWNER lp_migrator").format(sql.Identifier(name))
        )
        yield name
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture(scope="module")
def migrated(test_env: dict[str, str], scratch_db: str) -> Iterator[Conn]:
    """Admin connection to the scratch database with V001 applied once."""
    with psycopg.connect(**_conninfo(test_env, scratch_db)) as conn:
        assert migrate.apply(conn) == ["V001"]
        yield conn


@pytest.fixture
def db(test_env: dict[str, str], scratch_db: str, migrated: Conn) -> Iterator[Conn]:
    with psycopg.connect(**_conninfo(test_env, scratch_db), options="-c search_path=lp") as conn:
        yield conn


def _id(prefix: str) -> str:
    return prefix + "_" + "".join(random.choices(B32, k=26))  # noqa: S311


def _sha(seed: str) -> str:
    return hashlib.sha256(seed.encode()).hexdigest()


def insert(conn: Conn, table: str, **cols: Any) -> None:
    conn.execute(
        sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            sql.Identifier(table),
            sql.SQL(", ").join(map(sql.Identifier, cols)),
            sql.SQL(", ").join(sql.Placeholder() * len(cols)),
        ),
        list(cols.values()),
    )


def make_tenant(conn: Conn, **over: Any) -> str:
    t = "t" + secrets.token_hex(4)
    insert(
        conn,
        "tenant",
        **{
            "tenant": t,
            "timezone": "UTC",
            "first_week_start": MONDAY,
            "config_hash": _sha(t),
            "config_ref": "cfg",
            "created_at": T0,
            **over,
        },
    )
    return t


def make_scope(conn: Conn, t: str, week: date = MONDAY) -> None:
    insert(
        conn,
        "scope_control",
        tenant=t,
        week_start=week,
        scheduled_cutoff_utc=T0,
        due_at_utc=T0 + timedelta(hours=1),
        created_at=T0,
        updated_at=T0,
    )


def make_package(
    conn: Conn, t: str, revision: int = 1, replaces: str | None = None, reason: str | None = None
) -> str:
    pid = _sha(f"{t}-{revision}-{secrets.token_hex(4)}")
    insert(
        conn,
        "input_package",
        tenant=t,
        week_start=MONDAY,
        revision=revision,
        package_id=pid,
        replaces_package_id=replaces,
        reason=reason,
        manifest_ref="m",
        files="[]",
        created_at_submitted=T0,
        arrival_at=T0,
    )
    return pid


def make_run(conn: Conn, t: str, pkg: str) -> str:
    rid = _id("run")
    insert(
        conn,
        "run",
        tenant=t,
        run_id=rid,
        week_start=MONDAY,
        kind="scheduled",
        run_key=_sha(rid),
        plan="{}",
        plan_sha256=_sha("p"),
        package_id=pkg,
        package_revision=1,
        capture_ids=[],
        cutoff_utc=T0,
        config_hash=_sha("c"),
        build_id="b",
        mode="test",
        base_generation=0,
        parent_operation_id=_id("op"),
        requested_by="u",
        correlation_id="cor_x",
        state="planned",
        created_at=T0,
    )
    return rid


def make_attempt(conn: Conn, t: str, run: str) -> str:
    aid = _id("att")
    insert(
        conn,
        "attempt",
        tenant=t,
        attempt_id=aid,
        run_id=run,
        attempt_no=1,
        state="running",
        warehouse_namespace="w",
        normalized_prefix="n",
        release_prefix="r",
        build_id="b",
        started_at=T0,
    )
    return aid


def make_release(conn: Conn, t: str, run: str, attempt: str, pkg: str) -> str:
    """Must run inside a transaction that set app.activation_op."""
    rel = _id("rel")
    insert(
        conn,
        "release",
        tenant=t,
        release_id=rel,
        week_start=MONDAY,
        run_id=run,
        attempt_id=attempt,
        run_key=_sha(run),
        package_id=pkg,
        package_revision=1,
        capture_ids=[],
        cutoff_utc=T0,
        config_hash=_sha("c"),
        build_id="b",
        mode="test",
        manifest_ref="m",
        manifest_sha256=_sha("m"),
        semantic_digest=_sha("s"),
        row_count=0,
        dq_outcome="pass",
        published_at=T0,
        created_by_operation_id=_id("op"),
    )
    return rel


def activation_ctx(conn: Conn) -> None:
    conn.execute("SELECT set_config('app.activation_op', %s, true)", [_id("op")])


def chain(conn: Conn) -> tuple[str, str, str, str]:
    t = make_tenant(conn)
    make_scope(conn, t)
    pkg = make_package(conn, t)
    run = make_run(conn, t, pkg)
    return t, pkg, run, make_attempt(conn, t, run)


# --- migration runner -------------------------------------------------------------------------


def test_migrate_applies_once_then_noop(migrated: Conn) -> None:
    assert migrate.check(migrated) == []
    assert migrate.apply(migrated) == []
    assert migrated.execute("SELECT version FROM public.lp_schema_migrations").fetchall() == [("V001",)]


def test_drift_detected_after_recorded_sha_changes(test_env: dict[str, str], tmp_path: Path) -> None:
    name = f"lp_drift_{secrets.token_hex(4)}"
    shutil.copy(migrate.MIGRATIONS_DIR / "V001__control_plane.sql", tmp_path)
    with psycopg.connect(**_conninfo(test_env, "launchpad")) as admin:
        admin.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE template0 OWNER lp_migrator").format(sql.Identifier(name))
        )
        try:
            with psycopg.connect(**_conninfo(test_env, name)) as conn:
                assert migrate.apply(conn, tmp_path) == ["V001"]
                conn.execute("UPDATE public.lp_schema_migrations SET sha256 = repeat('0', 64)")
                with pytest.raises(migrate.MigrationDrift):
                    migrate.apply(conn, tmp_path)
        finally:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))


# --- constraints ------------------------------------------------------------------------------


def test_bad_id_domain_rejected(db: Conn) -> None:
    t, pkg, run, _ = chain(db)
    with pytest.raises(psycopg.errors.CheckViolation):
        insert(
            db,
            "attempt",
            tenant=t,
            attempt_id="att_UPPERCASE0000000000000000x",
            run_id=run,
            attempt_no=2,
            state="running",
            warehouse_namespace="w",
            normalized_prefix="n",
            release_prefix="r",
            build_id="b",
            started_at=T0,
        )
    with pytest.raises(psycopg.errors.CheckViolation):  # wrong prefix, right body
        db.execute("SELECT %s::att_id", [_id("run")])


def test_non_monday_week_start_rejected(db: Conn) -> None:
    t = make_tenant(db)
    with pytest.raises(psycopg.errors.CheckViolation):
        make_scope(db, t, MONDAY + timedelta(days=1))


def test_revision_above_one_needs_replaces_and_reason(db: Conn) -> None:
    t = make_tenant(db)
    make_scope(db, t)
    p1 = make_package(db, t)
    with pytest.raises(psycopg.errors.CheckViolation):
        make_package(db, t, revision=2)
    with pytest.raises(psycopg.errors.CheckViolation):
        make_package(db, t, revision=2, replaces=p1)
    make_package(db, t, revision=2, replaces=p1, reason="late file")


@pytest.mark.parametrize("stmt", ["UPDATE {} SET {} = {}", "DELETE FROM {}"])
def test_append_only_tables_reject_update_delete(db: Conn, stmt: str) -> None:
    t, pkg, run, att = chain(db)
    insert(
        db,
        "audit_event",
        at=T0,
        tenant=t,
        event_type="dispatch",
        operation_id=_id("op"),
        actor="u",
        correlation_id="c",
    )
    with db.transaction():
        activation_ctx(db)
        make_release(db, t, run, att, pkg)
    cases = [
        ("input_package", "reason", "'x'"),
        ("audit_event", "actor", "'y'"),
        ("release", "build_id", "'y'"),
    ]
    for table, col, val in cases:
        q = stmt.format(table, col, val) if stmt.startswith("UPDATE") else stmt.format(table)
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            db.execute(q.encode())


def test_truncate_rejected(db: Conn) -> None:
    with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
        db.execute("TRUNCATE audit_event")


def test_release_serving_active_need_activation_context(db: Conn) -> None:
    t, pkg, run, att = chain(db)
    with pytest.raises(psycopg.Error, match="activation context required"):
        make_release(db, t, run, att, pkg)
    with db.transaction():
        activation_ctx(db)
        rel = make_release(db, t, run, att, pkg)
    serving = {
        "tenant": t,
        "release_id": rel,
        "week_start": MONDAY,
        "brand": "b",
        "hcp_id": "h",
        "territory": "tt",
        "engagement_count": 1,
        "allowed_channels": [],
        "eligible_channel_count": 0,
        "reason_codes": [],
        "channel_status": [],
        "evidence_refs": [],
    }
    active = {
        "tenant": t,
        "week_start": MONDAY,
        "release_id": rel,
        "generation": 1,
        "activated_at": T0,
        "activated_by_operation_id": _id("op"),
    }
    with pytest.raises(psycopg.Error, match="activation context required"):
        insert(db, "serving_hcp_weekly", **serving)
    with pytest.raises(psycopg.Error, match="activation context required"):
        insert(db, "active_release", **active)
    with db.transaction():
        activation_ctx(db)
        insert(db, "serving_hcp_weekly", **serving)
        insert(db, "active_release", **active)
    with db.transaction():
        activation_ctx(db)
        db.execute("UPDATE active_release SET generation = 2 WHERE tenant = %s", [t])
        with pytest.raises(psycopg.errors.RaiseException, match="exactly 1"):
            db.execute("UPDATE active_release SET generation = 4 WHERE tenant = %s", [t])


def test_scope_control_cutoff_immutable_and_head_monotonic(db: Conn) -> None:
    t = make_tenant(db)
    make_scope(db, t)
    p1 = make_package(db, t)
    p2 = make_package(db, t, revision=2, replaces=p1, reason="r")
    db.execute(
        "UPDATE scope_control SET intake_head_revision = 1, intake_head_package_id = %s WHERE tenant=%s",
        [p1, t],
    )
    db.execute(
        "UPDATE scope_control SET intake_head_revision = 2, intake_head_package_id = %s WHERE tenant = %s",
        [p2, t],
    )
    with pytest.raises(psycopg.errors.RaiseException, match="immutable/monotonic"):
        db.execute(
            "UPDATE scope_control SET scheduled_cutoff_utc = %s WHERE tenant = %s",
            [T0 + timedelta(days=1), t],
        )
    with pytest.raises(psycopg.errors.RaiseException, match="immutable/monotonic"):
        db.execute(
            "UPDATE scope_control SET intake_head_revision = 1, intake_head_package_id = %s WHERE tenant=%s",
            [p1, t],
        )


def test_delivery_work_scheduled_checks(db: Conn) -> None:
    t = make_tenant(db)
    make_scope(db, t)
    base: dict[str, Any] = {
        "tenant": t,
        "week_start": MONDAY,
        "trigger_type": "scheduled",
        "trigger_key": "scheduled",
        "cutoff_utc": T0,
        "due_at_utc": T0,
        "state": "pending",
        "sla_status": "pending",
        "correlation_id": "cor_" + "a" * 26,
        "mode": "test",
        "created_at": T0,
        "updated_at": T0,
    }

    def work(**over: Any) -> None:
        cols = {**base, "work_id": _id("wrk"), "airflow_run_id": secrets.token_hex(8), **over}
        insert(db, "delivery_work", **cols)

    for bad in (
        {"trigger_key": "correction:abc"},  # scheduled needs key 'scheduled'
        {"due_at_utc": None},  # scheduled needs due
        {"sla_status": "n/a"},  # scheduled needs an SLA status
        {"state": "published"},  # needs release id
        {"state": "held"},  # needs hold code
    ):
        with pytest.raises(psycopg.errors.CheckViolation):
            work(**bad)
    work()
    work(trigger_type="correction", trigger_key="correction:abc", sla_status="n/a", due_at_utc=None)
