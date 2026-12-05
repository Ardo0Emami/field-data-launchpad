"""Package manifest, package_id and revision-chain decision (design 02 section 3)."""

import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from datetime import date, datetime
from typing import Any, Literal, NamedTuple, Protocol, TypeVar

from pydantic import BaseModel, ConfigDict, ValidationError, ValidationInfo, field_validator, model_validator

from launchpad.canonical_json import dumps_bytes

MAX_MANIFEST_BYTES = 64 * 1024
MAX_FILE_BYTES = 10 * 1024 * 1024
LOGICAL_NAMES = frozenset({"identity", "territory", "eligibility", "rx_weekly"})
_TENANT = re.compile(r"^[a-z][a-z0-9_]{1,31}$")
_HEX64 = re.compile(r"^[0-9a-f]{64}$")
_CREATED = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{6})?Z$")


class ManifestInvalid(ValueError):  # noqa: N818 - name fixed by design
    pass


class PackageConflict(Exception):  # noqa: N818 - name fixed by design
    pass


class ManifestFile(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    logical_name: Literal["identity", "territory", "eligibility", "rx_weekly"]
    bytes: int
    rows: int
    sha256: str

    @field_validator("bytes")
    @classmethod
    def _bytes(cls, v: int) -> int:
        if not 0 <= v <= MAX_FILE_BYTES:
            raise ValueError("bytes out of range")
        return v

    @field_validator("rows")
    @classmethod
    def _rows(cls, v: int, info: ValidationInfo) -> int:
        cap = (info.context or {}).get("row_cap", 100000)
        if not 0 <= v <= cap:
            raise ValueError("rows out of range")
        return v

    @field_validator("sha256")
    @classmethod
    def _sha(cls, v: str) -> str:
        if not _HEX64.match(v):
            raise ValueError("sha256 must be 64 lowercase hex")
        return v


class PackageManifest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    schema_version: Literal[1]
    tenant: str
    week_start: str
    revision: int
    created_at: str
    replaces_package_id: str | None = None
    reason: str | None = None
    files: list[ManifestFile]

    @field_validator("tenant")
    @classmethod
    def _tenant(cls, v: str) -> str:
        if not _TENANT.match(v):
            raise ValueError("bad tenant slug")
        return v

    @field_validator("week_start")
    @classmethod
    def _monday(cls, v: str) -> str:
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", v) or date.fromisoformat(v).weekday() != 0:
            raise ValueError("week_start must be a Monday date")
        return v

    @field_validator("created_at")
    @classmethod
    def _created(cls, v: str) -> str:
        if not _CREATED.match(v):
            raise ValueError("created_at must be UTC Z format")
        datetime.fromisoformat(v[:-1])
        return v

    @model_validator(mode="after")
    def _chain_fields(self) -> "PackageManifest":
        if self.revision < 1:
            raise ValueError("revision must be >= 1")
        if self.revision == 1:
            if self.replaces_package_id is not None or self.reason is not None:
                raise ValueError("revision 1 forbids replaces_package_id and reason")
        else:
            if self.replaces_package_id is None or not _HEX64.match(self.replaces_package_id):
                raise ValueError("replaces_package_id required (64 lowercase hex)")
            if self.reason is None or not 1 <= len(self.reason) <= 500:
                raise ValueError("reason required (1..500 chars)")
        if {f.logical_name for f in self.files} != LOGICAL_NAMES or len(self.files) != 4:
            raise ValueError("files must be exactly the four logical names")
        return self


def _no_dup_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    d: dict[str, Any] = {}
    for k, v in pairs:
        if k in d:
            raise ValueError("duplicate JSON key")
        d[k] = v
    return d


def _reject_constant(name: str) -> Any:
    raise ValueError(f"non-finite number {name}")


def parse_manifest(raw: bytes, expected_tenant: str, row_cap: int = 100000) -> tuple[PackageManifest, str]:
    if len(raw) > MAX_MANIFEST_BYTES:
        raise ManifestInvalid("manifest larger than 64 KiB")
    try:
        obj = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_dup_keys, parse_constant=_reject_constant)
        manifest = PackageManifest.model_validate(obj, context={"row_cap": row_cap})
        package_id = hashlib.sha256(dumps_bytes(obj)).hexdigest()
    except (ValueError, ValidationError) as e:  # ValidationError and JSON/unicode errors are ValueErrors
        raise ManifestInvalid(str(e)) from e
    if manifest.tenant != expected_tenant:
        raise ManifestInvalid("manifest tenant does not match ingest target")
    return manifest, package_id


class Head(NamedTuple):
    revision: int
    package_id: str


def decide(
    manifest: PackageManifest, package_id: str, head: Head | None, stored: Mapping[int, str]
) -> Literal["accepted", "noop_duplicate"]:
    rev = manifest.revision
    if rev in stored:
        if stored[rev] == package_id:
            return "noop_duplicate"
        raise PackageConflict(f"revision {rev} already stored with different content")
    if head is None:
        if rev == 1:
            return "accepted"
        raise PackageConflict("no parent revision for this week")
    if rev == 1:
        raise PackageConflict("revision 1 already exists for this week")
    if rev != head.revision + 1:
        raise PackageConflict(f"revision {rev} does not follow head {head.revision}")
    if manifest.replaces_package_id != head.package_id:
        raise PackageConflict("replaces_package_id is not the head package")
    return "accepted"


class _Arrived(Protocol):
    @property
    def revision(self) -> int: ...
    @property
    def arrival_at(self) -> datetime: ...


P = TypeVar("P", bound=_Arrived)


def select_scheduled(packages: Iterable[P], cutoff: datetime) -> P | None:
    return max((p for p in packages if p.arrival_at <= cutoff), key=lambda p: p.revision, default=None)
