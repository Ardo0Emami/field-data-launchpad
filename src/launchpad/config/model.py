"""Tenant config contract (docs/design/02 section 1). All cross-field problems are reported together."""

import re
from collections.abc import Callable
from datetime import datetime, timedelta
from typing import Literal
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_core import InitErrorDetails, PydanticCustomError, ValidationError

from launchpad.contracts.csv_rules import FILES

TENANT_SLUG = re.compile(r"^[a-z][a-z0-9_]{1,31}$")
SAFE_ID = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,63}$")

CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,31}$")
SECRET_REF = re.compile(r"^env:[A-Z][A-Z0-9_]{2,63}$")
ORIGIN = re.compile(r"^https?://[a-z0-9.-]+(:[0-9]{1,5})?$")
HHMM = re.compile(r"^([01][0-9]|2[0-3]):[0-5][0-9]$")

CANONICAL_COLUMNS = {name: tuple(c.name for c in cols) for name, cols in FILES.items()}


_Bad = Callable[[str, tuple[str, ...], str], None]
_Ident = Callable[..., None]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceConfig(_Strict):
    adapter: Literal["veeva_vql", "salesforce_soql"]
    base_url: str
    allowed_origins: list[str] = Field(min_length=1, max_length=5)
    secret_ref: str
    id_namespace: str
    bootstrap_instant: datetime


class ScopeConfig(_Strict):
    brands: list[str] = Field(min_length=1, max_length=20)
    territories: list[str] = Field(min_length=1, max_length=20)
    channels: list[str] = Field(min_length=1, max_length=20)


class FilesConfig(_Strict):
    delimiter: Literal[",", ";"]
    row_cap: int = Field(default=100000, ge=1, le=100000)
    aliases: dict[str, dict[str, str]] = {}
    additive_columns: dict[str, list[str]] = {}
    allow_empty: bool = False


class DeliveryConfig(_Strict):
    cutoff_local_time: str = "06:00"
    due_local_time: str = "09:00"


class AlertsConfig(_Strict):
    route: str


class TenantConfig(_Strict):
    schema_version: Literal[1]
    config_version: int = Field(ge=1)
    tenant: str
    timezone: str
    source: SourceConfig
    scope: ScopeConfig
    files: FilesConfig
    delivery: DeliveryConfig = DeliveryConfig()
    alerts: AlertsConfig

    @model_validator(mode="after")
    def _cross_checks(self) -> "TenantConfig":
        errs: list[InitErrorDetails] = []

        def bad(kind: str, loc: tuple[str, ...], msg: str) -> None:
            errs.append({"type": PydanticCustomError(kind, msg), "loc": loc, "input": None})

        def ident(
            rx: re.Pattern[str], value: str, loc: tuple[str, ...], kind: str = "unsafe_identifier"
        ) -> None:
            if not rx.match(value):
                bad(kind, loc, f"does not match {rx.pattern}")

        ident(TENANT_SLUG, self.tenant, ("tenant",))
        try:
            ZoneInfo(self.timezone)
        except Exception:  # unknown key, malformed key, missing tz database
            bad("tz_unknown", ("timezone",), "not an IANA timezone")

        s = self.source
        ident(SECRET_REF, s.secret_ref, ("source", "secret_ref"), "bad_secret_ref")
        ident(SAFE_ID, s.id_namespace, ("source", "id_namespace"))
        if s.id_namespace == "rx":
            bad("reserved_namespace", ("source", "id_namespace"), "must not be rx")
        if s.bootstrap_instant.utcoffset() != timedelta(0):
            bad("not_utc", ("source", "bootstrap_instant"), "must be UTC (Z)")
        if len(set(s.allowed_origins)) != len(s.allowed_origins):
            bad("not_unique", ("source", "allowed_origins"), "duplicates")
        for o in s.allowed_origins:
            ident(ORIGIN, o, ("source", "allowed_origins"), "bad_origin")
        self._check_base_url(bad)

        for name in ("brands", "territories", "channels"):
            values: list[str] = getattr(self.scope, name)
            if len(set(values)) != len(values):
                bad("not_unique", ("scope", name), "duplicates")
            for v in values:
                ident(CODE, v, ("scope", name))

        self._check_files(ident, bad)

        d = self.delivery
        times_ok = True
        for f in ("cutoff_local_time", "due_local_time"):
            if not HHMM.match(getattr(d, f)):
                times_ok = False
                bad("bad_time", ("delivery", f), "must be HH:MM")
        if times_ok and d.due_local_time <= d.cutoff_local_time:
            bad("bad_time", ("delivery", "due_local_time"), "must be later than cutoff_local_time")

        ident(SAFE_ID, self.alerts.route, ("alerts", "route"))
        if errs:
            raise ValidationError.from_exception_data("TenantConfig", errs)
        return self

    def _check_base_url(self, bad: _Bad) -> None:
        url = self.source.base_url
        try:
            u = urlsplit(url)
            _ = u.port  # raises on a malformed port
        except ValueError:
            u = None
        if (
            u is None
            or u.scheme not in ("http", "https")
            or not u.hostname
            or "@" in u.netloc
            or u.query
            or u.fragment
            or "?" in url
            or "#" in url
            or url.endswith("/")
        ):
            bad("bad_base_url", ("source", "base_url"), "http(s), no userinfo/query/fragment/trailing slash")
        elif f"{u.scheme}://{u.netloc}" not in self.source.allowed_origins:
            bad("origin_not_allowed", ("source", "base_url"), "origin not in allowed_origins")

    def _check_files(self, ident: _Ident, bad: _Bad) -> None:
        f = self.files
        for logical in sorted(set(f.aliases) | set(f.additive_columns)):
            canon = CANONICAL_COLUMNS.get(logical)
            if canon is None:
                bad("unknown_logical_name", ("files", logical), "not one of the four files")
                continue
            taken = set(canon)
            added = f.additive_columns.get(logical, [])
            for a in added:
                ident(SAFE_ID, a, ("files", "additive_columns", logical))
                if a in taken:
                    bad(
                        "duplicate_alias",
                        ("files", "additive_columns", logical),
                        "collides with another name",
                    )
                taken.add(a)
            wires: set[str] = set()
            targets: set[str] = set()
            for wire, target in f.aliases.get(logical, {}).items():
                loc = ("files", "aliases", logical)
                ident(SAFE_ID, wire, loc)
                if target not in canon:
                    bad("unknown_canonical_column", loc, "target is not a canonical column of this file")
                if wire.lower() in wires or target in targets:
                    bad("duplicate_alias", loc, "wire name or target repeated")
                if wire != target and (wire in taken or wire.lower() in {t.lower() for t in taken}):
                    bad("duplicate_alias", loc, "wire name collides with a canonical or additive name")
                wires.add(wire.lower())
                targets.add(target)
