import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any

import yaml

ACTIONS = ("raise", "delay", "kill", "corrupt")


class InjectedFault(Exception):  # noqa: N818 - name fixed by design
    pass


class NoFaults:
    def hit(self, point: str) -> str | None:
        return None


class ScriptedFaults:
    def __init__(
        self,
        entries: list[dict[str, Any]],
        hits_log_path: Path,
        exit_fn: Callable[[int], None] = os._exit,
    ) -> None:
        for e in entries:
            if e.get("action") not in ACTIONS:
                raise ValueError(f"bad fault action: {e.get('action')!r}")
        self._entries = entries
        self._seen: dict[int, int] = {}  # entry index -> matching hits so far
        self._log = hits_log_path
        self._exit = exit_fn

    @classmethod
    def from_yaml(
        cls, path: Path, hits_log_path: Path, exit_fn: Callable[[int], None] = os._exit
    ) -> "ScriptedFaults":
        data = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or []
        if isinstance(data, dict):
            data = data["faults"]
        return cls(data, hits_log_path, exit_fn)

    def hit(self, point: str) -> str | None:
        for i, e in enumerate(self._entries):
            if e["point"] != point:
                continue
            n = self._seen.get(i, 0)
            self._seen[i] = n + 1
            after, times = e.get("after", 0), e.get("times", 1)
            if not after <= n < after + times:
                continue
            action = e["action"]
            self._log.parent.mkdir(parents=True, exist_ok=True)
            line = {"point": point, "action": action, "arg": e.get("arg"), "hit": n + 1, "pid": os.getpid()}
            with self._log.open("a", encoding="utf-8") as f:
                f.write(json.dumps(line, sort_keys=True) + "\n")
            if action == "raise":
                raise InjectedFault(f"{point}: {e.get('arg')}")
            if action == "kill":
                self._exit(137)
            return str(action)
        return None
