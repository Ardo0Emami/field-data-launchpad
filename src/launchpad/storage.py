import base64
import hashlib
import os
from collections.abc import Mapping
from typing import Any, Literal

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

BUCKETS = frozenset({"fdl-landing", "fdl-normalized", "fdl-releases"})


class ObjectConflict(Exception):  # noqa: N818
    """An object already exists with different content."""


class ChecksumMismatch(Exception):  # noqa: N818
    """Stored or supplied bytes do not match the expected SHA-256."""


def split_key(key: str) -> tuple[str, str]:
    bucket, sep, name = key.partition("/")
    bad = (
        not sep
        or bucket not in BUCKETS
        or not name
        or name.startswith("/")
        or "//" in name
        or "\\" in key
        or "\0" in key
        or ".." in name.split("/")
    )
    if bad:
        raise ValueError("invalid object key")
    return bucket, name


def _code(e: ClientError) -> str:
    return str(e.response.get("Error", {}).get("Code", ""))


class S3ObjectStore:
    def __init__(self, client: Any) -> None:
        self._c = client

    @property
    def client(self) -> Any:
        return self._c

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "S3ObjectStore":
        env = os.environ if env is None else env
        client = boto3.client(
            "s3",
            endpoint_url=env.get("LP_S3_ENDPOINT_URL") or None,
            aws_access_key_id=env["LP_S3_ACCESS_KEY"],
            aws_secret_access_key=env["LP_S3_SECRET_KEY"],
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        return cls(client)

    def get(self, key: str) -> bytes:
        bucket, name = split_key(key)
        data: bytes = self._c.get_object(Bucket=bucket, Key=name)["Body"].read()
        return data

    def head(self, key: str) -> int | None:
        bucket, name = split_key(key)
        try:
            return int(self._c.head_object(Bucket=bucket, Key=name)["ContentLength"])
        except ClientError as e:
            if _code(e) in ("404", "NoSuchKey", "NotFound"):
                return None
            raise

    def verify(self, key: str, sha256: str) -> None:
        if hashlib.sha256(self.get(key)).hexdigest() != sha256:
            raise ChecksumMismatch(key)

    def put_if_absent(self, key: str, data: bytes, sha256: str) -> Literal["created", "exists"]:
        bucket, name = split_key(key)
        digest = hashlib.sha256(data).digest()
        if digest.hex() != sha256:
            raise ChecksumMismatch(key)
        for attempt in (0, 1):
            try:
                self._c.put_object(
                    Bucket=bucket,
                    Key=name,
                    Body=data,
                    IfNoneMatch="*",
                    ChecksumSHA256=base64.b64encode(digest).decode(),
                )
                return "created"
            except ClientError as e:
                code = _code(e)
                if code in ("412", "PreconditionFailed"):
                    if hashlib.sha256(self.get(key)).hexdigest() == sha256:
                        return "exists"
                    raise ObjectConflict(key) from e
                if code in ("409", "ConditionalRequestConflict") and attempt == 0:
                    continue
                raise
        raise AssertionError("unreachable")
