import json
import re
from pathlib import Path

from typer.testing import CliRunner

from launchpad.cli import app
from launchpad.validate import validate_configs

ROOT = Path(__file__).resolve().parents[2]
SHIPPED = [ROOT / "configs/alder.yml", ROOT / "configs/birch.yml"]


def _variant(tmp_path: Path, old: str, new: str) -> Path:
    p = tmp_path / "birch.yml"
    p.write_text((ROOT / "configs/birch.yml").read_text().replace(old, new), encoding="utf-8")
    return p


def test_a02_shipped_configs_valid() -> None:
    for r in validate_configs(SHIPPED)["results"]:
        assert r["valid"] and r["errors"] == []
        assert re.fullmatch(r"[0-9a-f]{64}", r["config_hash"])


def test_a02_unknown_key_invalid(tmp_path: Path) -> None:
    p = _variant(tmp_path, "alerts:", "surprise: 1\nalerts:")
    r = CliRunner().invoke(app, ["validate-config", str(p)])
    assert r.exit_code == 2
    res = json.loads(r.output)["results"][0]
    assert not res["valid"] and res["config_hash"] is None and res["errors"][0]["type"] == "extra_forbidden"


def test_a02_bad_delimiter_invalid(tmp_path: Path) -> None:
    p = _variant(tmp_path, 'delimiter: ";"', 'delimiter: "|"')
    r = CliRunner().invoke(app, ["validate-config", str(p), "--format", "text"])
    assert r.exit_code == 2 and "FAIL" in r.output


def test_a02_cli_json_all_valid() -> None:
    r = CliRunner().invoke(app, ["validate-config", *map(str, SHIPPED)])
    assert r.exit_code == 0
    assert [x["tenant"] for x in json.loads(r.output)["results"]] == ["alder", "birch"]
