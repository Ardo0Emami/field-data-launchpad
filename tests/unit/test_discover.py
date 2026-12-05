import json
from pathlib import Path

from typer.testing import CliRunner

from launchpad.cli import app
from launchpad.config.loader import load_config
from launchpad.discover import discover_package

ROOT = Path(__file__).resolve().parents[2]
PKG = ROOT / "fixtures/packages"


def _file(rep: dict, name: str) -> dict:  # type: ignore[type-arg]
    return next(f for f in rep["files"] if f["name"] == name)


def test_birch_approved_additive_not_unknown() -> None:
    rep = discover_package(PKG / "birch/2026-11-16/r1", ";", load_config(ROOT / "configs/birch.yml"))
    rx = _file(rep, "rx_weekly.csv")
    assert "region_note" in rx["headers"]
    assert rx["unknown_headers"] == [] and rx["missing_headers"] == []
    assert rep["delimiter"] == ";"


def test_alder_unknown_and_missing() -> None:
    rep = discover_package(PKG / "alder/2026-11-16/r1", None, load_config(ROOT / "configs/alder.yml"))
    rx = _file(rep, "rx_weekly.csv")
    assert rep["delimiter"] == ","
    assert rx["unknown_headers"] == ["script_volume"]
    assert rx["missing_headers"] == ["script_total"]
    assert any("script_volume" in w for w in rep["warnings"])


def test_types_and_distribution() -> None:
    rep = discover_package(PKG / "alder/2026-11-09/r1", ",")
    cols = {c["name"]: c for c in _file(rep, "rx_weekly.csv")["columns"]}
    assert cols["week"]["observed_type"] == "date"
    assert cols["script_total"]["observed_type"] == "int"
    assert {d["value"] for d in cols["brand_id"]["distribution"]} == {"A", "B"}
    assert "min" not in cols["brand_id"] and cols["script_total"]["min"] == "0"
    ts = {c["name"]: c for c in _file(rep, "identity.csv")["columns"]}["valid_from"]
    assert ts["observed_type"] == "timestamp"


def test_max_records_bounds() -> None:
    rep = discover_package(PKG / "alder/2026-11-09/r1", ",", max_records=1)
    assert _file(rep, "rx_weekly.csv")["rows"] == 1
    assert any("stopped" in w for w in rep["warnings"])


def test_cli_discover() -> None:
    r = CliRunner().invoke(app, ["discover", "--package", str(PKG / "alder/2026-11-09/r1")])
    assert r.exit_code == 0 and json.loads(r.output)["files"]
    assert (
        CliRunner()
        .invoke(app, ["discover", "--package", str(PKG / "alder/2026-11-09/r1"), "--format", "text"])
        .exit_code
        == 0
    )
    assert CliRunner().invoke(app, ["discover", "--package", str(PKG / "nope")]).exit_code == 2
    assert CliRunner().invoke(app, ["discover", "--package", str(PKG), "--delimiter", "|"]).exit_code == 2
