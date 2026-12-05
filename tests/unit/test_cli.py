import subprocess

import pytest
from typer.testing import CliRunner

from launchpad import buildinfo
from launchpad.cli import app


def test_version_flag() -> None:
    result = CliRunner().invoke(app, ["--version"])
    assert result.exit_code == 0
    assert result.output.startswith("launchpad 0.1.0 (")


def test_build_id_falls_back_to_env(monkeypatch: pytest.MonkeyPatch) -> None:
    def no_git(*args: object, **kwargs: object) -> None:
        raise FileNotFoundError("git")

    monkeypatch.setattr(subprocess, "run", no_git)
    monkeypatch.setenv("LAUNCHPAD_BUILD_ID", "ci-42")
    assert buildinfo.build_id() == "ci-42"
    monkeypatch.delenv("LAUNCHPAD_BUILD_ID")
    assert buildinfo.build_id() == "unknown"
