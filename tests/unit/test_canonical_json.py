import pytest

from launchpad import canonical_json as cj
from launchpad.hashing import sha256_hex


def test_golden_bytes() -> None:
    obj = {"b": [1, {"z": None, "a": True}], "a": "héllo ✓", "": 1.5}
    assert cj.dumps_bytes(obj) == '{"":1.5,"a":"héllo ✓","b":[1,{"a":true,"z":null}]}'.encode()
    assert cj.dumps(obj) == '{"":1.5,"a":"héllo ✓","b":[1,{"a":true,"z":null}]}'


def test_nan_raises() -> None:
    with pytest.raises(ValueError):
        cj.dumps({"x": float("nan")})


def test_sha256_known() -> None:
    assert sha256_hex(b"abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
