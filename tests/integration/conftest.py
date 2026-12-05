import os
from collections.abc import Iterator
from pathlib import Path

import pytest

ENV_FILE = Path(__file__).parents[2] / ".env.test"


def _load(path: Path) -> dict[str, str]:
    pairs = (ln.split("=", 1) for ln in path.read_text().splitlines() if "=" in ln and not ln.startswith("#"))
    return {k.strip(): v.strip() for k, v in pairs}


@pytest.fixture(scope="session")
def test_env() -> Iterator[dict[str, str]]:
    """Env of the test Compose project, with service endpoints mapped to host ports."""
    env = _load(ENV_FILE)
    env["PGHOST"] = "127.0.0.1"
    env["PGPORT"] = env["PG_HOST_PORT"]
    env["LP_S3_ENDPOINT_URL"] = f"http://127.0.0.1:{env['MINIO_HOST_PORT']}"
    saved = dict(os.environ)
    os.environ.update(env)
    yield env
    os.environ.clear()
    os.environ.update(saved)
