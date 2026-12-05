import os
from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path

from launchpad.clock import DemoClock, FrozenClock, SystemClock
from launchpad.faults import NoFaults, ScriptedFaults
from launchpad.ports import Clock, FaultInjector
from launchpad.settings import Settings


def build_clock(
    settings: Settings,
    demo_reader: Callable[[], datetime] | None = None,
    frozen: FrozenClock | None = None,
) -> Clock:
    if settings.mode == "prod":
        return SystemClock()
    if settings.mode == "demo":
        if demo_reader is None:
            raise ValueError("demo mode requires demo_reader")
        return DemoClock(demo_reader)
    return frozen if frozen is not None else SystemClock()


def build_faults(settings: Settings, env: Mapping[str, str]) -> FaultInjector:
    script = env.get("LAUNCHPAD_FAULTS")
    if settings.mode != "test" or not script:
        return NoFaults()
    return ScriptedFaults.from_yaml(Path(script), Path("var/faults") / f"hits-{os.getpid()}.jsonl")
