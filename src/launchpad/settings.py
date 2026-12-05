from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal, cast

Mode = Literal["demo", "test", "prod"]
MODES = ("demo", "test", "prod")
AWS_VARS = ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
FIXTURE_PREFIX = "fixture-"


class ModeGuardError(Exception):
    pass


@dataclass(frozen=True)
class Settings:
    mode: Mode

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        mode = env.get("LAUNCHPAD_MODE")
        if mode not in MODES:
            raise ModeGuardError(f"LAUNCHPAD_MODE must be one of {MODES}, got {mode!r}")
        return cls(mode=cast(Mode, mode))


def validate_mode_guards(env: Mapping[str, str], mode: Mode) -> None:
    if mode == "prod":
        if env.get("LAUNCHPAD_FAULTS"):
            raise ModeGuardError("prod refuses LAUNCHPAD_FAULTS")
        if any(v.startswith(FIXTURE_PREFIX) for v in env.values()):
            raise ModeGuardError("prod refuses fixture credentials")
        if env.get("LP_S3_ENDPOINT_URL"):
            raise ModeGuardError("prod refuses LP_S3_ENDPOINT_URL")
        if env.get("LAUNCHPAD_CLOCK") in ("frozen", "demo"):
            raise ModeGuardError("prod refuses a non-system clock")
    else:
        for name in AWS_VARS:
            if name in env and not env[name].startswith(FIXTURE_PREFIX):
                raise ModeGuardError(f"{mode} refuses real {name}")


def require_mode(settings: Settings, *allowed: Mode, command: str) -> None:
    if settings.mode not in allowed:
        raise ModeGuardError(f"{command} is not available in {settings.mode} mode")
