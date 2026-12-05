import json
import os
import secrets
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec

KID = "fixture-1"
CURSOR_KID = "fixture-k1"


def _one_line(pem: bytes) -> str:
    return pem.decode().strip().replace("\n", "\\n")


def render(template: str) -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    private = _one_line(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    public = _one_line(
        key.public_key().public_bytes(
            serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
        )
    )
    special = {
        "__GENERATE_EC_PRIVATE__": private,
        "__GENERATE_EC_PUBLIC_JSON__": json.dumps({KID: public}),
        "__GENERATE_HEX32_JSON__": json.dumps({CURSOR_KID: secrets.token_hex(32)}),
    }
    out = template
    for placeholder, value in special.items():
        out = out.replace(placeholder, value)
    while "__GENERATE__" in out:
        out = out.replace("__GENERATE__", "fixture-" + secrets.token_hex(12), 1)
    return out


def init_env(example: Path, out: Path, force: bool) -> None:
    """Write a filled env file; raises FileExistsError if out exists and force is unset."""
    text = render(example.read_text())
    flags = os.O_WRONLY | os.O_CREAT | (os.O_TRUNC if force else os.O_EXCL)
    fd = os.open(out, flags, 0o600)
    with os.fdopen(fd, "w", newline="\n") as f:
        f.write(text)
    out.chmod(0o600)  # O_TRUNC keeps the mode of a pre-existing file
