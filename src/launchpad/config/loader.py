import json
from pathlib import Path
from typing import Any

import yaml

from launchpad import canonical_json, hashing
from launchpad.config.model import TenantConfig


class ConfigError(ValueError):
    pass


class _UniqueKeyLoader(yaml.SafeLoader):
    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        seen: set[Any] = set()
        for key_node, _ in node.value:
            key = self.construct_object(key_node, deep=True)
            if key in seen:
                raise ConfigError(f"duplicate_key: {key!r} (line {key_node.start_mark.line + 1})")
            seen.add(key)
        return super().construct_mapping(node, deep)


def load_config(path: Path | str) -> TenantConfig:
    p = Path(path)
    cfg = TenantConfig.model_validate(yaml.load(p.read_text(encoding="utf-8"), Loader=_UniqueKeyLoader))  # noqa: S506
    if p.stem != cfg.tenant:
        raise ConfigError(f"tenant_mismatch: file stem {p.stem!r} != tenant {cfg.tenant!r}")
    return cfg


def config_hash(cfg: TenantConfig) -> str:
    return hashing.sha256_hex(canonical_json.dumps_bytes(cfg.model_dump(mode="json")))


def export_json_schema(directory: Path | str) -> Path:
    out = Path(directory) / "tenant_config.schema.json"
    out.write_text(
        json.dumps(TenantConfig.model_json_schema(), sort_keys=True, indent=2) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    return out
