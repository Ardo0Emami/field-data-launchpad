import json
import re
import stat
from pathlib import Path

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec
from typer.testing import CliRunner

from launchpad.cli import app

ROOT = Path(__file__).resolve().parents[2]
SECRET_LINE = re.compile(r"^(?P<k>[A-Z0-9_]+)=(?P<v>.*)$")
PLAIN = {"MINIO_ROOT_USER", "AIRFLOW_ADMIN_USER", "LAUNCHPAD_CURSOR_ACTIVE_KID"}


def _parse(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text().splitlines():
        m = SECRET_LINE.match(line)
        if m:
            out[m["k"]] = m["v"]
    return out


def _run(tmp_path: Path, example: str, *extra: str) -> tuple[object, Path]:
    out = tmp_path / ".env"
    r = CliRunner().invoke(app, ["env", "init", "--example", str(ROOT / example), "--out", str(out), *extra])
    return r, out


@pytest.mark.parametrize("example", [".env.example", ".env.test.example"])
def test_generates_fixture_values(tmp_path: Path, example: str) -> None:
    r, out = _run(tmp_path, example)
    assert r.exit_code == 0  # type: ignore[attr-defined]
    assert r.output.strip() == str(out)  # type: ignore[attr-defined]
    text = out.read_text()
    assert "__GENERATE" not in text
    env = _parse(out)
    for k, v in env.items():
        if k.endswith(("PASSWORD", "SECRET", "_KEY")) or k.startswith("LP_USER_PASSWORD"):
            assert v.startswith("fixture-"), k
    assert re.fullmatch(r"fixture-[0-9a-f]{24}", env["POSTGRES_PASSWORD"])
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
    for v in env.values():
        if len(v) > 8 and v not in text[:0]:
            assert v not in r.output  # type: ignore[attr-defined]


def test_keys_parse_and_match(tmp_path: Path) -> None:
    _, out = _run(tmp_path, ".env.example")
    env = _parse(out)
    priv = serialization.load_pem_private_key(
        env["LAUNCHPAD_TOKEN_SIGNING_KEY_PEM"].replace("\\n", "\n").encode(), None
    )
    assert isinstance(priv, ec.EllipticCurvePrivateKey)
    assert priv.curve.name == "secp256r1"
    pubs = json.loads(env["LAUNCHPAD_JWT_PUBLIC_KEYS"])
    assert list(pubs) == ["fixture-1"]
    pub = serialization.load_pem_public_key(pubs["fixture-1"].replace("\\n", "\n").encode())
    assert pub.public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    ) == priv.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    cursors = json.loads(env["LAUNCHPAD_CURSOR_KEYS"])
    assert list(cursors) == ["fixture-k1"] == [env["LAUNCHPAD_CURSOR_ACTIVE_KID"]]
    assert re.fullmatch(r"[0-9a-f]{64}", cursors["fixture-k1"])


def test_refuses_overwrite_unless_forced(tmp_path: Path) -> None:
    _, out = _run(tmp_path, ".env.example")
    first = out.read_text()
    r, _ = _run(tmp_path, ".env.example")
    assert r.exit_code == 2  # type: ignore[attr-defined]
    assert out.read_text() == first
    r, _ = _run(tmp_path, ".env.example", "--force")
    assert r.exit_code == 0  # type: ignore[attr-defined]
    assert out.read_text() != first
    assert stat.S_IMODE(out.stat().st_mode) == 0o600
