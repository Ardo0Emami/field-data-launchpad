import hashlib
import json
from datetime import UTC, datetime
from typing import Any, NamedTuple

import pytest

from launchpad.contracts.manifest import (
    Head,
    ManifestInvalid,
    PackageConflict,
    decide,
    parse_manifest,
    select_scheduled,
)

SHA = "a" * 64
P1 = "1" * 64
P2 = "2" * 64
NAMES = ["identity", "territory", "eligibility", "rx_weekly"]


def files(names: list[str] = NAMES) -> list[dict[str, Any]]:
    return [{"logical_name": n, "bytes": 10, "rows": 2, "sha256": SHA} for n in names]


def body(**over: Any) -> dict[str, Any]:
    d: dict[str, Any] = {
        "schema_version": 1,
        "tenant": "alder",
        "week_start": "2026-11-09",
        "revision": 1,
        "created_at": "2026-11-17T21:00:00.000000Z",
        "replaces_package_id": None,
        "reason": None,
        "files": files(),
    }
    d.update(over)
    return {k: v for k, v in d.items() if v != "__absent__"}


def parse(**over: Any) -> tuple[Any, str]:
    return parse_manifest(json.dumps(body(**over)).encode(), "alder")


def rev(n: int, parent: str | None) -> tuple[Any, str]:
    if n == 1:
        return parse(revision=1)
    return parse(revision=n, replaces_package_id=parent, reason="fix")


def test_case_01_rev1_no_head_accepted() -> None:
    m, pid = rev(1, None)
    assert decide(m, pid, None, {}) == "accepted"


def test_case_02_same_package_noop() -> None:
    m, pid = rev(1, None)
    assert decide(m, pid, Head(1, pid), {1: pid}) == "noop_duplicate"


def test_case_03_same_revision_different_content() -> None:
    m, pid = rev(1, None)
    with pytest.raises(PackageConflict):
        decide(m, pid, Head(1, P1), {1: P1})


def test_case_04_rev1_with_head_different_id() -> None:
    m, pid = rev(1, None)
    with pytest.raises(PackageConflict):
        decide(m, pid, Head(2, P2), {1: P1, 2: P2})


def test_case_05_rev_n_no_head() -> None:
    m, pid = rev(2, P1)
    with pytest.raises(PackageConflict):
        decide(m, pid, None, {})


def test_case_06_next_revision_replacing_head() -> None:
    m, pid = rev(2, P1)
    assert decide(m, pid, Head(1, P1), {1: P1}) == "accepted"


@pytest.mark.parametrize("n", [3, 1])
def test_case_07_gap_or_older_number(n: int) -> None:
    m, pid = rev(n, P1)
    with pytest.raises(PackageConflict):
        decide(m, pid, Head(2, P2), {2: P2})


@pytest.mark.parametrize("parent", [P1, "f" * 64])
def test_case_08_stale_or_unknown_parent(parent: str) -> None:
    m, pid = rev(3, parent)
    with pytest.raises(PackageConflict):
        decide(m, pid, Head(2, P2), {1: P1, 2: P2})


@pytest.mark.parametrize(
    "over",
    [
        {"revision": 2, "replaces_package_id": P1, "reason": None},
        {"revision": 2, "replaces_package_id": None, "reason": "x"},
        {"revision": 2, "replaces_package_id": "__absent__", "reason": "__absent__"},
        {"revision": 1, "reason": "x"},
        {"revision": 1, "replaces_package_id": P1},
    ],
)
def test_case_09_reason_and_parent_rules(over: dict[str, Any]) -> None:
    with pytest.raises(ManifestInvalid):
        parse(**over)


def test_case_10_wrong_tenant() -> None:
    with pytest.raises(ManifestInvalid):
        parse_manifest(json.dumps(body()).encode(), "birch")


def test_case_10_non_monday() -> None:
    with pytest.raises(ManifestInvalid):
        parse(week_start="2026-11-10")


@pytest.mark.parametrize("n", [3, 5])
def test_case_10_wrong_file_count(n: int) -> None:
    with pytest.raises(ManifestInvalid):
        parse(files=files((NAMES * 2)[:n]))


def test_case_10_unknown_key() -> None:
    with pytest.raises(ManifestInvalid):
        parse(extra=1)


def test_case_13_reused_file_bytes_accepted() -> None:
    m, pid = rev(2, P1)  # same file sha values as revision 1
    assert decide(m, pid, Head(1, P1), {1: P1}) == "accepted"


def test_package_id_golden() -> None:
    f = '{"bytes":10,"logical_name":"NAME","rows":2,"sha256":"SHA"}'
    canonical = (
        '{"created_at":"2026-11-17T21:00:00.000000Z","files":[FILES],"reason":null,'
        '"replaces_package_id":null,"revision":1,"schema_version":1,'
        '"tenant":"alder","week_start":"2026-11-09"}'
    )
    files_json = ",".join(f.replace("NAME", n).replace("SHA", SHA) for n in NAMES)
    canonical = canonical.replace("FILES", files_json)
    _, pid = parse()
    assert pid == hashlib.sha256(canonical.encode()).hexdigest()


def test_null_vs_absent_changes_id() -> None:
    assert parse()[1] != parse(reason="__absent__")[1]


def test_duplicate_key_rejected() -> None:
    raw = json.dumps(body()).replace('"revision": 1', '"revision": 1, "revision": 1').encode()
    with pytest.raises(ManifestInvalid):
        parse_manifest(raw, "alder")


def test_row_cap_and_size_limits() -> None:
    with pytest.raises(ManifestInvalid):
        parse_manifest(json.dumps(body()).encode(), "alder", row_cap=1)
    with pytest.raises(ManifestInvalid):
        parse_manifest(b" " * 65537, "alder")


class Pkg(NamedTuple):
    revision: int
    arrival_at: datetime


def test_selection_inclusive_at_cutoff() -> None:
    cut = datetime(2026, 11, 18, 11, tzinfo=UTC)
    p1 = Pkg(1, datetime(2026, 11, 17, 21, tzinfo=UTC))
    p2 = Pkg(2, cut)
    p3 = Pkg(3, datetime(2026, 11, 18, 11, 0, 0, 1, tzinfo=UTC))
    assert select_scheduled([p1, p2, p3], cut) == p2
    assert select_scheduled([p3], cut) is None
