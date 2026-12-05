import importlib.util
import json
from pathlib import Path

import pytest

from launchpad import hashing
from launchpad.config.loader import load_config
from launchpad.contracts.csv_rules import DetailCode, count_logical_records, parse_rows
from launchpad.contracts.manifest import parse_manifest

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "fixtures"
_spec = importlib.util.spec_from_file_location("gen_fixtures", ROOT / "scripts" / "gen_fixtures.py")
assert _spec and _spec.loader
gen = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gen)

PKGS = sorted(FIX.glob("packages/*/*/r*"))
FILES = ("identity", "territory", "eligibility", "rx_weekly")
W1_CUTOFFS = ("2026-11-18T11:00:00.000000Z", "2026-11-18T14:00:00.000000Z")


def _tree(root: Path) -> dict[str, bytes]:
    return {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file() and p.relative_to(root).parts[0] != "expected" and p.name != "README.md"
    }


def test_regeneration_matches_checked_in_tree(tmp_path: Path) -> None:
    gen.generate(tmp_path)
    fresh = _tree(tmp_path)
    assert fresh == _tree(FIX)
    pinned = {
        line.split("  ", 1)[1]: line.split("  ", 1)[0]
        for line in (FIX / "MANIFEST.sha256").read_text().splitlines()
    }
    assert pinned == {k: hashing.sha256_hex(v) for k, v in fresh.items() if k != "MANIFEST.sha256"}
    assert list(pinned) == sorted(pinned)


def test_six_packages() -> None:
    assert len(PKGS) == 6


@pytest.mark.parametrize("pkg", PKGS, ids=lambda p: "/".join(p.parts[-3:]))
def test_manifest_and_csvs(pkg: Path) -> None:
    tenant, week, rev = pkg.parts[-3], pkg.parts[-2], int(pkg.name[1:])
    cfg = load_config(ROOT / "configs" / f"{tenant}.yml")
    raw = (pkg / "manifest.json").read_bytes()
    m, _pid = parse_manifest(raw, tenant)
    assert (m.week_start, m.revision) == (week, rev)
    if rev > 1:
        prev = (pkg.parent / f"r{rev - 1}" / "manifest.json").read_bytes()
        assert m.replaces_package_id == hashing.sha256_hex(prev)
    vocab = {"brand": cfg.scope.brands, "territory": cfg.scope.territories, "channel": cfg.scope.channels}
    expected_codes: set[DetailCode] = set()
    if (tenant, week, rev) == ("alder", "2026-11-16", 1):
        expected_codes = {DetailCode.HEADER_MISSING_COLUMN, DetailCode.HEADER_UNKNOWN_COLUMN}
    if (tenant, week) == ("birch", "2026-11-16"):
        expected_codes = {DetailCode.ADDITIVE_COLUMN}
    got: list[DetailCode] = []
    for f in m.files:
        data = (pkg / f"{f.logical_name}.csv").read_bytes()
        assert (f.bytes, f.sha256) == (len(data), hashing.sha256_hex(data))
        assert f.rows == count_logical_records(data, cfg.files.delimiter)
        res = parse_rows(
            f.logical_name,
            data,
            cfg.files.delimiter,
            cfg.files.aliases.get(f.logical_name, {}),
            cfg.files.additive_columns.get(f.logical_name, []),
            vocab,
            cfg.files.row_cap,
        )
        got += [v.code for v in res.violations]
    assert sorted(got) == sorted(expected_codes)
    if (tenant, week, rev) == ("alder", "2026-11-16", 1):
        assert len(got) == 2


def test_revision_chain_reasons() -> None:
    r = {
        n: json.loads((FIX / f"packages/alder/2026-11-16/r{n}/manifest.json").read_text()) for n in (1, 2, 3)
    }
    assert r[1]["reason"] is None and r[1]["replaces_package_id"] is None
    assert r[2]["reason"] == "Restore script_total header"
    assert r[3]["reason"] == "Corrected U1 weekly total"


def test_isolated_capture_counts_match_expected() -> None:
    recs = [json.loads(x) for x in (FIX / "crm/alder/isolated.jsonl").read_text().splitlines()]
    versions = {(r["event_id"], r["source_updated_at"]): r for r in recs}
    winners: dict[str, dict[str, object]] = {}
    for (eid, _), r in sorted(versions.items()):
        winners[eid] = r  # sorted by update time within an event: last wins
    live = [w for w in winners.values() if not w["is_deleted"]]
    got = {
        "physical": len(recs),
        "identical_copies": len(recs) - len(versions),
        "distinct_versions": len(versions),
        "superseded": len(versions) - len(winners),
        "visible_tombstones": len(winners) - len(live),
        "matched": len(live),
        "engaged": sum(w["event_type"] == "ENGAGED" for w in live),
        "sent": sum(w["event_type"] == "SENT" for w in live),
    }
    assert got == json.loads((FIX / "expected/isolated_capture.json").read_text())
    assert [r["seq"] for r in recs] == list(range(1, 10))


def test_late_event_available_after_w1_cutoffs() -> None:
    recs = [json.loads(x) for x in (FIX / "crm/birch/multiweek.jsonl").read_text().splitlines()]
    (late,) = [r for r in recs if r["event_id"] == "EV-W1-007"]
    assert all(late["available_at"] > c for c in W1_CUTOFFS)
