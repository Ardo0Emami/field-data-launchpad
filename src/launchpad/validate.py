"""validate-config (design 02 section 6)."""

from collections.abc import Iterable
from datetime import date
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from launchpad.config.loader import ConfigError, config_hash, load_config
from launchpad.timebase import cutoff, week_bounds

SMOKE_WEEKS = (date(2026, 3, 2), date(2026, 10, 26))  # either side of both DST changes


def _validate(path: str) -> dict[str, Any]:
    errors: list[dict[str, str]] = []
    cfg = None
    try:
        cfg = load_config(path)
        for w in SMOKE_WEEKS:
            week_bounds(cfg.timezone, w)
            cutoff(cfg.timezone, w, cfg.delivery.cutoff_local_time)
    except ValidationError as e:
        errors = [
            {"loc": ".".join(str(x) for x in d["loc"]), "type": d["type"], "msg": d["msg"]}
            for d in e.errors()
        ]
    except ConfigError as e:
        kind, _, msg = str(e).partition(": ")
        errors = [{"loc": "", "type": kind, "msg": msg}]
    except (OSError, yaml.YAMLError, ValueError) as e:  # ValueError covers timebase smoke failures
        errors = [{"loc": "", "type": type(e).__name__, "msg": str(e)}]
    ok = not errors and cfg is not None
    return {
        "path": path,
        "valid": ok,
        "tenant": cfg.tenant if ok and cfg else None,
        "config_hash": config_hash(cfg) if ok and cfg else None,
        "errors": errors,
    }


def validate_configs(paths: Iterable[Path | str]) -> dict[str, Any]:
    return {"results": [_validate(str(p)) for p in paths]}
