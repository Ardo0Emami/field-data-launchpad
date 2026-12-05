import random

import pytest

from launchpad import ids


@pytest.mark.parametrize("prefix", ids.PREFIXES)
def test_matches_pattern(prefix: str) -> None:
    assert ids.PATTERN[prefix].match(ids.new(prefix))


def test_time_ordered() -> None:
    rng = random.Random(1)
    out = [ids.new("run", clock_ms=1_700_000_000_000 + i * 1000, rng=rng) for i in range(50)]
    assert out == sorted(out)  # plain string order follows time
    assert len(set(out)) == 50


def test_deterministic_and_uuid7_bits() -> None:
    a = ids.new("rel", clock_ms=1, rng=random.Random(5))
    assert a == ids.new("rel", clock_ms=1, rng=random.Random(5))
    n = _decode(a)
    assert (n >> 76) & 0xF == 7 and (n >> 62) & 3 == 2 and n >> 80 == 1


def _decode(s: str) -> int:
    n = 0
    for c in s.split("_")[1]:
        n = n << 5 | ids.ALPHABET.index(c)
    return n >> 2


def test_bad_prefix() -> None:
    with pytest.raises(ValueError):
        ids.new("xyz")
