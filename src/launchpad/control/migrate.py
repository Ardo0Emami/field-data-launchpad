"""Minimal forward-only migration runner for the control-plane schema (run as lp_migrator)."""

import hashlib
import os
import re
from pathlib import Path

import psycopg
import typer

MIGRATIONS_DIR = Path(__file__).parents[3] / "db" / "migrations"
_NAME = re.compile(r"^V(\d+)__.+\.sql$")


class MigrationDrift(RuntimeError):  # noqa: N818 - name fixed by the design
    """An applied migration file no longer matches the checksum recorded when it ran."""


def connect() -> psycopg.Connection[tuple[object, ...]]:
    return psycopg.connect(
        host=os.environ.get("PGHOST", "localhost"),
        port=int(os.environ.get("PGPORT", "5432")),
        dbname=os.environ.get("PGDATABASE", "launchpad"),
        user="lp_migrator",
        password=os.environ["LP_PG_MIGRATOR_PASSWORD"],
        autocommit=True,
    )


def migration_files(directory: Path = MIGRATIONS_DIR) -> list[tuple[str, bytes]]:
    """(version, sql) ordered by numeric version, so V010 sorts after V002."""
    found = [(int(m.group(1)), p) for p in directory.glob("V*.sql") if (m := _NAME.match(p.name))]
    return [(p.name.split("__")[0], p.read_bytes()) for _, p in sorted(found)]


def _recorded(conn: psycopg.Connection[tuple[object, ...]]) -> dict[str, str]:
    conn.execute(
        b"CREATE TABLE IF NOT EXISTS public.lp_schema_migrations (version text PRIMARY KEY, "
        b"sha256 text NOT NULL, applied_at timestamptz NOT NULL DEFAULT clock_timestamp())"
    )
    return {
        str(v): str(s) for v, s in conn.execute(b"SELECT version, sha256 FROM public.lp_schema_migrations")
    }


def _plan(conn: psycopg.Connection[tuple[object, ...]], directory: Path) -> list[tuple[str, bytes, str]]:
    """Pending (version, sql, sha256); raises MigrationDrift on any changed applied file."""
    recorded = _recorded(conn)
    pending = []
    for version, sql in migration_files(directory):
        digest = hashlib.sha256(sql).hexdigest()
        if version not in recorded:
            pending.append((version, sql, digest))
        elif recorded[version] != digest:
            raise MigrationDrift(f"{version} changed after it was applied")
    return pending


def check(conn: psycopg.Connection[tuple[object, ...]], directory: Path = MIGRATIONS_DIR) -> list[str]:
    return [v for v, _, _ in _plan(conn, directory)]


def apply(conn: psycopg.Connection[tuple[object, ...]], directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply pending files in order, one transaction each (conn must be autocommit)."""
    done = []
    for version, sql, digest in _plan(conn, directory):
        with conn.transaction():
            conn.execute(sql)
            conn.execute(
                b"INSERT INTO public.lp_schema_migrations (version, sha256) VALUES (%s, %s)",
                (version, digest),
            )
        done.append(version)
    return done


db_app = typer.Typer(help="Control-plane database.")


@db_app.callback()
def _group() -> None:
    """Control-plane database."""


@db_app.command()
def migrate(
    check_only: bool = typer.Option(False, "--check", help="Exit 3 when migrations are pending."),
) -> None:
    """Apply pending migrations (exit 4 on checksum drift)."""
    try:
        with connect() as conn:
            if check_only:
                pending = check(conn)
                typer.echo(f"pending: {', '.join(pending) or 'none'}")
                raise typer.Exit(3 if pending else 0)
            typer.echo(f"applied: {', '.join(apply(conn)) or 'none'}")
    except MigrationDrift as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(4) from exc


if __name__ == "__main__":
    migrate(check_only=False)
