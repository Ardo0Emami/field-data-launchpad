import hashlib
from pathlib import Path
from typing import Any

import pytest

from launchpad.control import migrate


class FakeConn:
    def __init__(self, recorded: dict[str, str]) -> None:
        self.recorded = dict(recorded)
        self.executed: list[bytes] = []

    def execute(self, query: bytes, params: tuple[str, str] | None = None) -> list[tuple[str, str]]:
        if params:
            self.recorded[params[0]] = params[1]
        elif query.startswith(b"SELECT"):
            return list(self.recorded.items())
        elif not query.startswith(b"CREATE TABLE"):
            self.executed.append(query)
        return []

    def transaction(self) -> Any:
        return open(__file__)  # any context manager


def _write(d: Path, name: str, body: bytes) -> str:
    (d / name).write_bytes(body)
    return hashlib.sha256(body).hexdigest()


def test_files_ordered_numerically_and_non_matching_ignored(tmp_path: Path) -> None:
    for n in ("V010__c.sql", "V002__b.sql", "V001__a.sql", "notes.sql", "V3.sql"):
        _write(tmp_path, n, n.encode())
    assert [v for v, _ in migrate.migration_files(tmp_path)] == ["V001", "V002", "V010"]


def test_apply_runs_only_pending_in_order(tmp_path: Path) -> None:
    sha1 = _write(tmp_path, "V001__a.sql", b"-- one")
    _write(tmp_path, "V002__b.sql", b"-- two")
    conn: Any = FakeConn({"V001": sha1})
    assert migrate.check(conn, tmp_path) == ["V002"]
    assert migrate.apply(conn, tmp_path) == ["V002"]
    assert conn.executed == [b"-- two"]
    assert migrate.check(conn, tmp_path) == []


def test_drift_raises_before_applying_anything(tmp_path: Path) -> None:
    _write(tmp_path, "V001__a.sql", b"-- one")
    _write(tmp_path, "V002__b.sql", b"-- two")
    conn: Any = FakeConn({"V001": "0" * 64})
    with pytest.raises(migrate.MigrationDrift):
        migrate.apply(conn, tmp_path)
    assert conn.executed == []
