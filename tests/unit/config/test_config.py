import copy
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from launchpad.config.loader import ConfigError, config_hash, export_json_schema, load_config
from launchpad.config.model import TenantConfig

ROOT = Path(__file__).resolve().parents[3]
ALDER = ROOT / "configs" / "alder.yml"


def base() -> dict[str, Any]:
    return yaml.safe_load(ALDER.read_text(encoding="utf-8"))  # type: ignore[no-any-return]


def types_of(raw: dict[str, Any]) -> list[str]:
    with pytest.raises(ValidationError) as ei:
        TenantConfig.model_validate(raw)
    return [e["type"] for e in ei.value.errors()]


def write(tmp_path: Path, text: str, name: str = "alder.yml") -> Path:
    p = tmp_path / name
    p.write_text(text, encoding="utf-8")
    return p


def test_shipped_configs_load() -> None:
    a = load_config(ALDER)
    b = load_config(ROOT / "configs" / "birch.yml")
    assert (a.tenant, a.files.delimiter, a.timezone) == ("alder", ",", "America/Toronto")
    assert (b.tenant, b.files.delimiter, b.source.adapter) == ("birch", ";", "salesforce_soql")
    assert a.files.aliases["rx_weekly"]["script_total"] == "rx_count"
    assert config_hash(a) != config_hash(b)


def test_hash_stable_across_order_comments_quoting_and_defaults(tmp_path: Path) -> None:
    want = config_hash(load_config(ALDER))
    reordered = """# comment
alerts: {route: "alder_ops"}
tenant: 'alder'
schema_version: 1
config_version: 1
timezone: America/Toronto
scope:
  channels: [EMAIL, REP_CALL]  # trailing
  territories: [EAST, WEST]
  brands: [A, B]
source:
  bootstrap_instant: 2026-10-01T00:00:00Z
  id_namespace: veeva
  secret_ref: env:ALDER_CRM_SECRET
  allowed_origins: ['http://mock-crm:8081']
  base_url: "http://mock-crm:8081/t/alder"
  adapter: veeva_vql
files:
  delimiter: ','
  aliases:
    rx_weekly: {script_total: rx_count, week: week_start, brand_id: brand, provider_id: external_hcp_id}
"""
    assert config_hash(load_config(write(tmp_path, reordered))) == want


def test_hash_changes_with_config_version() -> None:
    raw = base()
    raw["config_version"] = 2
    assert config_hash(TenantConfig.model_validate(raw)) != config_hash(load_config(ALDER))


def test_a02_unknown_key_rejected_top_level_and_nested() -> None:
    top = base()
    top["extra"] = 1
    assert "extra_forbidden" in types_of(top)
    nested = base()
    nested["files"]["bogus"] = 1
    assert "extra_forbidden" in types_of(nested)
    nested2 = base()
    nested2["delivery"]["bogus"] = 1
    assert "extra_forbidden" in types_of(nested2)


def test_a02_duplicate_yaml_key_rejected(tmp_path: Path) -> None:
    text = ALDER.read_text(encoding="utf-8").replace(
        "config_version: 1\n", "config_version: 1\nconfig_version: 2\n"
    )
    with pytest.raises(ConfigError, match="duplicate_key"):
        load_config(write(tmp_path, text))


def test_file_stem_must_equal_tenant(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="tenant_mismatch"):
        load_config(write(tmp_path, ALDER.read_text(encoding="utf-8"), "other.yml"))


def test_a02_duplicate_alias_case_insensitive_rejected() -> None:
    raw = base()
    raw["files"]["aliases"]["rx_weekly"] = {"Prov": "external_hcp_id", "prov": "brand"}
    assert "duplicate_alias" in types_of(raw)


def test_a02_two_wires_for_one_canonical_rejected() -> None:
    raw = base()
    raw["files"]["aliases"]["rx_weekly"] = {"a1": "brand", "a2": "brand"}
    assert "duplicate_alias" in types_of(raw)


def test_a02_alias_wire_collides_with_canonical_or_additive() -> None:
    raw = base()
    raw["files"]["aliases"]["rx_weekly"] = {"week_start": "brand"}
    assert "duplicate_alias" in types_of(raw)
    raw = base()
    raw["files"]["additive_columns"] = {"rx_weekly": ["note"]}
    raw["files"]["aliases"]["rx_weekly"] = {"note": "brand"}
    assert "duplicate_alias" in types_of(raw)


def test_a02_additive_collides_with_canonical() -> None:
    raw = base()
    raw["files"]["additive_columns"] = {"rx_weekly": ["rx_count"]}
    assert "duplicate_alias" in types_of(raw)


def test_alias_target_and_file_names_checked() -> None:
    raw = base()
    raw["files"]["aliases"] = {"rx_weekly": {"x": "nope"}, "nofile": {"y": "brand"}}
    assert {"unknown_canonical_column", "unknown_logical_name"} <= set(types_of(raw))


@pytest.mark.parametrize(
    "path,value",
    [
        (("tenant",), "Alder"),
        (("tenant",), "a"),
        (("tenant",), "a-b"),
        (("scope", "brands"), ["a"]),
        (("scope", "territories"), ["E AST"]),
        (("scope", "channels"), ["X;DROP"]),
        (("alerts", "route"), "1route"),
        (("source", "id_namespace"), "bad-ns"),
        (("files", "additive_columns"), {"rx_weekly": ["a b"]}),
        (("files", "aliases"), {"rx_weekly": {"a-b": "brand"}}),
    ],
)
def test_a02_unsafe_identifiers_rejected(path: tuple[str, ...], value: Any) -> None:
    raw = base()
    node = raw
    for k in path[:-1]:
        node = node[k]
    node[path[-1]] = value
    assert "unsafe_identifier" in types_of(raw)


def test_a02_origin_not_allowed() -> None:
    raw = base()
    raw["source"]["base_url"] = "http://evil.example:8081/t/alder"
    assert "origin_not_allowed" in types_of(raw)


@pytest.mark.parametrize(
    "url",
    [
        "http://mock-crm:8081/",
        "ftp://mock-crm:8081/t",
        "http://u:p@mock-crm:8081/t",
        "http://mock-crm:8081/t?x=1",
        "http://mock-crm:8081/t#f",
    ],
)
def test_a02_bad_base_url(url: str) -> None:
    raw = base()
    raw["source"]["base_url"] = url
    assert "bad_base_url" in types_of(raw)


def test_a02_bad_timezone() -> None:
    raw = base()
    raw["timezone"] = "Mars/Olympus"
    assert "tz_unknown" in types_of(raw)


def test_a02_bad_delimiter() -> None:
    for bad in ("|", "\t", ""):
        raw = base()
        raw["files"]["delimiter"] = bad
        assert "literal_error" in types_of(raw)
    for ok in (",", ";"):
        raw = base()
        raw["files"]["delimiter"] = ok
        TenantConfig.model_validate(raw)


@pytest.mark.parametrize("ref", ["ALDER_CRM_SECRET", "env:lower", "env:AB", "env:", "ENV:ABC"])
def test_secret_ref_format(ref: str) -> None:
    raw = base()
    raw["source"]["secret_ref"] = ref
    assert "bad_secret_ref" in types_of(raw)


def test_misc_field_rules() -> None:
    raw = base()
    raw["source"]["id_namespace"] = "rx"
    raw["delivery"] = {"cutoff_local_time": "09:00", "due_local_time": "06:00"}
    raw["files"]["row_cap"] = 100001
    raw["files"]["allow_empty"] = "maybe"
    raw["source"]["bootstrap_instant"] = "2026-10-01T00:00:00+02:00"
    errs = set(types_of(raw))
    assert {"less_than_equal", "bool_parsing"} <= errs  # structural errors stop the cross checks
    raw["files"]["row_cap"] = 5
    raw["files"]["allow_empty"] = True
    assert {"reserved_namespace", "bad_time", "not_utc"} <= set(types_of(raw))


def test_all_cross_field_errors_reported_together() -> None:
    raw = base()
    raw["tenant"] = "BAD"
    raw["timezone"] = "Nope/Nope"
    raw["source"]["base_url"] = "http://other:1/t"
    assert set(types_of(raw)) == {"unsafe_identifier", "tz_unknown", "origin_not_allowed"}


def test_defaults_filled_before_hash() -> None:
    raw = copy.deepcopy(base())
    del raw["delivery"], raw["files"]["row_cap"], raw["files"]["allow_empty"]
    cfg = TenantConfig.model_validate(raw)
    assert cfg.delivery.due_local_time == "09:00" and cfg.files.row_cap == 100000
    assert config_hash(cfg) == config_hash(load_config(ALDER))


def test_schema_file_matches_regenerated_output(tmp_path: Path) -> None:
    out = export_json_schema(tmp_path)
    assert out.name == "tenant_config.schema.json"
    assert out.read_bytes() == (ROOT / "contracts" / "tenant_config.schema.json").read_bytes()
