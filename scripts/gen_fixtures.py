"""Write the synthetic fixture tree (see fixtures/README.md); `expected/` is never touched."""

import argparse
import csv
import io
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from launchpad import canonical_json, hashing
from launchpad.config.loader import load_config
from launchpad.config.model import TenantConfig

ROOT = Path(__file__).resolve().parent.parent
TENANTS = ("alder", "birch")
VALID_FROM = "2026-10-01T00:00:00Z"
# (hcp_id, crm alias, rx alias, brand, territory, alder (EMAIL, REP_CALL), birch (EMAIL, REP_CALL))
HCPS = [
    ("HCP-001", "C-1001", "R-2001", "A", "EAST", ("DENY", "ALLOW"), ("DENY", "ALLOW")),
    ("HCP-002", "C-1002", "R-2002", "A", "EAST", ("ALLOW", "DENY"), ("ALLOW", "DENY")),
    ("HCP-003", "C-1003", "R-2003", "A", "WEST", ("UNKNOWN", "UNKNOWN"), ("DENY", "DENY")),
    ("HCP-004", "C-1004", "R-2004", "B", "WEST", ("DENY", "ALLOW"), ("DENY", "ALLOW")),
]
RX = {"C-1001": 10, "C-1002": 0, "C-1004": 4}  # weekly rx by crm id; U3 has no row
# (tenant, week_start, revision, created_at, rx override for U1, reason)
PACKAGES = [
    ("alder", "2026-11-09", 1, "2026-11-17T21:00:00Z", None, None),
    ("birch", "2026-11-09", 1, "2026-11-17T21:00:00Z", None, None),
    ("alder", "2026-11-16", 1, "2026-11-24T21:00:00Z", None, None),
    ("alder", "2026-11-16", 2, "2026-11-25T16:00:00Z", None, "Restore script_total header"),
    ("alder", "2026-11-16", 3, "2026-11-26T16:00:00Z", 11, "Corrected U1 weekly total"),
    ("birch", "2026-11-16", 1, "2026-11-24T21:00:00Z", None, None),
]


def _csv(header: list[str], rows: list[list[str]], delimiter: str) -> bytes:
    buf = io.StringIO(newline="")
    w = csv.writer(buf, delimiter=delimiter, lineterminator="\n")
    w.writerow(header)
    w.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _package_files(
    cfg: TenantConfig, week: str, rx_u1: int | None, rename: bool, extra: bool
) -> dict[str, bytes]:
    d = cfg.files.delimiter
    ns = cfg.source.id_namespace
    wire = {canon: w for w, canon in cfg.files.aliases["rx_weekly"].items()}
    rx_header = [wire[c] for c in ("external_hcp_id", "brand", "week_start", "rx_count")]
    if rename:
        rx_header = [h if h != "script_total" else "script_volume" for h in rx_header]
    rx_rows = []
    for hcp, crm, rx_id, brand, _t, *_ in HCPS:
        if crm in RX:
            n = rx_u1 if (hcp == "HCP-001" and rx_u1 is not None) else RX[crm]
            rx_rows.append([rx_id, brand, week, str(n)])
    if extra:
        rx_header.append(cfg.files.additive_columns["rx_weekly"][0])
        rx_rows = [[*r, "north"] for r in rx_rows]
    tenant_idx = 5 if cfg.tenant == "alder" else 6
    return {
        "identity": _csv(
            ["id_namespace", "external_hcp_id", "hcp_id", "valid_from", "valid_to"],
            [[n, e, h[0], VALID_FROM, ""] for h in HCPS for n, e in ((ns, h[1]), ("rx", h[2]))],
            d,
        ),
        "territory": _csv(
            ["hcp_id", "brand", "territory", "valid_from", "valid_to"],
            [[h[0], h[3], h[4], VALID_FROM, ""] for h in HCPS],
            d,
        ),
        "eligibility": _csv(
            ["hcp_id", "brand", "channel", "status", "valid_from", "valid_to"],
            [
                [h[0], h[3], ch, h[tenant_idx][i], VALID_FROM, ""]
                for h in HCPS
                for i, ch in enumerate(("EMAIL", "REP_CALL"))
            ],
            d,
        ),
        "rx_weekly": _csv(rx_header, rx_rows, d),
    }


def _ts(d: date, days: int, hm: str) -> str:
    return f"{d + timedelta(days=days)}T{hm}:00.000000Z"


def _week_events(monday: str, n: int) -> list[dict[str, Any]]:
    d = date.fromisoformat(monday)
    eid = f"EV-W{n}-00"

    def ev(i: int, hcp: str, brand: str, ch: str, typ: str, at: tuple[int, str], upd: tuple[int, str]) -> Any:
        return _event(f"{eid}{i}", hcp, brand, ch, typ, _ts(d, *at), _ts(d, *upd))

    first = ev(1, "C-1001", "A", "REP_CALL", "ENGAGED", (1, "15:00"), (1, "15:05"))
    return [
        first,
        dict(first),
        ev(2, "C-1001", "A", "EMAIL", "ENGAGED", (2, "10:00"), (2, "10:01")),
        ev(2, "C-1001", "A", "EMAIL", "ENGAGED", (2, "11:00"), (3, "09:00")),
        ev(3, "C-1002", "A", "EMAIL", "ENGAGED", (2, "12:00"), (2, "12:01")),
        _event(f"{eid}3", None, None, None, None, None, _ts(d, 4, "08:00"), deleted=True),
        ev(4, "C-1002", "A", "EMAIL", "ENGAGED", (3, "14:00"), (3, "14:02")),
        ev(5, "C-1003", "A", "EMAIL", "ENGAGED", (3, "16:00"), (3, "16:01")),
        ev(6, "C-1004", "B", "REP_CALL", "SENT", (4, "13:00"), (4, "13:03")),
    ]


def _event(
    event_id: str,
    hcp: str | None,
    brand: str | None,
    channel: str | None,
    typ: str | None,
    event_at: str | None,
    updated: str,
    deleted: bool = False,
    available: str | None = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "external_hcp_id": hcp,
        "brand": brand,
        "channel": channel,
        "event_type": typ,
        "event_at": event_at,
        "source_updated_at": updated,
        "is_deleted": deleted,
        "available_at": available or updated,
    }


def _jsonl(events: list[dict[str, Any]]) -> bytes:
    lines = [canonical_json.dumps({**e, "seq": i}) for i, e in enumerate(events, 1)]
    return ("\n".join(lines) + "\n").encode("utf-8")


def generate(out: Path) -> None:
    cfgs = {t: load_config(ROOT / "configs" / f"{t}.yml") for t in TENANTS}
    files: dict[Path, bytes] = {}
    ids: dict[tuple[str, str, int], str] = {}
    for tenant, week, rev, created, rx_u1, reason in PACKAGES:
        cfg = cfgs[tenant]
        data = _package_files(
            cfg,
            week,
            rx_u1,
            rename=(tenant, week, rev) == ("alder", "2026-11-16", 1),
            extra=tenant == "birch" and week == "2026-11-16",
        )
        manifest = {
            "schema_version": 1,
            "tenant": tenant,
            "week_start": week,
            "revision": rev,
            "created_at": created.replace("Z", ".000000Z"),
            "replaces_package_id": ids[(tenant, week, rev - 1)] if rev > 1 else None,
            "reason": reason,
            "files": [
                {
                    "logical_name": n,
                    "bytes": len(b),
                    "rows": b.count(b"\n") - 1,  # no quoted newlines in these fixtures
                    "sha256": hashing.sha256_hex(b),
                }
                for n, b in data.items()
            ],
        }
        raw = canonical_json.dumps_bytes(manifest)
        ids[(tenant, week, rev)] = hashing.sha256_hex(raw)
        base = Path("packages") / tenant / week / f"r{rev}"
        files[base / "manifest.json"] = raw
        files.update({base / f"{n}.csv": b for n, b in data.items()})

    w1, w2 = _week_events("2026-11-09", 1), _week_events("2026-11-16", 2)
    extra = [
        _event("EV-W0-001", "C-1001", "A", "EMAIL", "ENGAGED", "2026-11-03T15:00:00.000000Z",
            "2026-11-03T15:01:00.000000Z"),
        _event("EV-W3-001", "C-1002", "A", "EMAIL", "ENGAGED", "2026-11-24T09:00:00.000000Z",
            "2026-11-24T09:01:00.000000Z"),
        _event(
            "EV-W1-007", "C-1004", "B", "REP_CALL", "ENGAGED", "2026-11-13T10:00:00.000000Z",
            "2026-11-17T10:00:00.000000Z", available="2026-11-18T15:00:00.000000Z",
        ),
    ]  # fmt: skip
    for t in TENANTS:
        files[Path("crm") / t / "isolated.jsonl"] = _jsonl(w1)
        files[Path("crm") / t / "multiweek.jsonl"] = _jsonl(w1 + w2 + extra)

    for rel, data in files.items():
        p = out / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    lines = [
        f"{hashing.sha256_hex(files[r])}  {r.as_posix()}\n" for r in sorted(files, key=lambda r: r.as_posix())
    ]
    (out / "MANIFEST.sha256").write_bytes("".join(lines).encode("utf-8"))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=ROOT / "fixtures")
    out: Path = ap.parse_args().out
    generate(out)
    sys.stdout.write(f"fixtures written to {out}\n")


if __name__ == "__main__":
    main()
