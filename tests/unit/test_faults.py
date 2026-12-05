import json
from pathlib import Path

import pytest

from launchpad.faults import InjectedFault, NoFaults, ScriptedFaults


def _script(tmp_path: Path, text: str) -> ScriptedFaults:
    p = tmp_path / "f.yaml"
    p.write_text(text)
    return ScriptedFaults.from_yaml(p, tmp_path / "hits.jsonl", exit_fn=codes.append)


codes: list[int] = []


def test_no_faults() -> None:
    assert NoFaults().hit("x") is None


def test_after_times_and_log(tmp_path: Path) -> None:
    f = _script(tmp_path, "- {point: p, action: corrupt, arg: 3, after: 1, times: 2}\n")
    assert [f.hit("p") for _ in range(5)] == [None, "corrupt", "corrupt", None, None]
    assert f.hit("other") is None
    lines = [json.loads(x) for x in (tmp_path / "hits.jsonl").read_text().splitlines()]
    assert [(x["point"], x["action"], x["arg"], x["hit"]) for x in lines] == [
        ("p", "corrupt", 3, 2),
        ("p", "corrupt", 3, 3),
    ]


def test_raise_default_once(tmp_path: Path) -> None:
    f = _script(tmp_path, "faults:\n  - {point: p, action: raise}\n")
    with pytest.raises(InjectedFault):
        f.hit("p")
    assert f.hit("p") is None
    assert len((tmp_path / "hits.jsonl").read_text().splitlines()) == 1


def test_delay_returns_action(tmp_path: Path) -> None:
    assert _script(tmp_path, "- {point: p, action: delay, arg: 2}\n").hit("p") == "delay"


def test_kill_uses_injected_exit(tmp_path: Path) -> None:
    codes.clear()
    _script(tmp_path, "- {point: p, action: kill}\n").hit("p")
    assert codes == [137]
    assert (tmp_path / "hits.jsonl").exists()


def test_bad_action(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        _script(tmp_path, "- {point: p, action: nope}\n")
