import random
import re
import time

ALPHABET = "234567abcdefghijklmnopqrstuvwxyz"  # ASCII-ordered so IDs sort by time as strings
PREFIXES = ("rel", "run", "att", "cap", "wrk", "op", "cor")
PATTERN = {p: re.compile(rf"^{p}_[a-z2-7]{{26}}$") for p in PREFIXES}
_SYSTEM_RNG = random.SystemRandom()


def _uuid7_int(clock_ms: int, rng: random.Random) -> int:
    """UUIDv7 (RFC 9562) as a 128-bit integer."""
    value = (clock_ms & (2**48 - 1)) << 80
    value |= 0x7 << 76  # version
    value |= rng.getrandbits(12) << 64  # rand_a
    value |= 0b10 << 62  # variant
    value |= rng.getrandbits(62)  # rand_b
    return value


def new(prefix: str, clock_ms: int | None = None, rng: random.Random | None = None) -> str:
    if prefix not in PATTERN:
        raise ValueError(f"unknown id prefix: {prefix!r}")
    if clock_ms is None:
        clock_ms = time.time_ns() // 1_000_000
    n = _uuid7_int(clock_ms, rng or _SYSTEM_RNG) << 2  # 128 -> 130 bits, keeps time ordering
    body = "".join(ALPHABET[(n >> shift) & 31] for shift in range(125, -1, -5))
    return f"{prefix}_{body}"
