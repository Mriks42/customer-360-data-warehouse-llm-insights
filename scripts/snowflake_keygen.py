"""Generate the Snowflake service user's key pair.

- Private key: RSA 2048, PKCS#8, encrypted with a random passphrase, written to
  ~/.snowflake/c360_loader_key.p8 (outside the repo, readable only by you).
- Passphrase and key path: written straight into .env, never printed.
- Public key: printed (it isn't secret) as the ALTER USER line for setup_snowflake.sql.

Why a key pair: Snowflake stores only the public key. Signing in proves possession of the
private key, which never leaves this machine, so there's no shared password to leak or
rotate on Snowflake's side.

Run:  uv run python -m scripts.snowflake_keygen [--force]
"""

from __future__ import annotations

import argparse
import os
import secrets
import sys
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from generators.config import REPO_ROOT

KEY_DIR = Path.home() / ".snowflake"
KEY_PATH = KEY_DIR / "c360_loader_key.p8"
PUB_PATH = KEY_DIR / "c360_loader_key.pub"
ENV_PATH = REPO_ROOT / ".env"


def generate(passphrase: str) -> tuple[bytes, str]:
    """(encrypted PKCS#8 PEM private key, public key body for RSA_PUBLIC_KEY)."""
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.BestAvailableEncryption(passphrase.encode()),
    )
    public_pem = (
        key.public_key()
        .public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo)
        .decode()
    )
    # Snowflake wants the base64 body without the BEGIN/END lines.
    body = "".join(line for line in public_pem.splitlines() if "-----" not in line)
    return private_pem, body


def set_env_vars(env_path: Path, values: dict[str, str]) -> None:
    """Set or append KEY=value lines in .env, keeping every other line untouched."""
    lines = env_path.read_text().splitlines() if env_path.exists() else []
    remaining = dict(values)
    for i, line in enumerate(lines):
        key = line.split("=", 1)[0].strip()
        if key in remaining:
            lines[i] = f"{key}={remaining.pop(key)}"
    if remaining:
        lines += ["", "# --- Snowflake key pair (written by scripts/snowflake_keygen.py) ---"]
        lines += [f"{k}={v}" for k, v in remaining.items()]
    env_path.write_text("\n".join(lines) + "\n")
    os.chmod(env_path, 0o600)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--force", action="store_true", help="replace an existing key")
    args = parser.parse_args(argv)

    if KEY_PATH.exists() and not args.force:
        print(f"{KEY_PATH} already exists. Use --force to replace it (then update Snowflake).")
        return 1
    passphrase = secrets.token_urlsafe(32)
    private_pem, public_body = generate(passphrase)

    KEY_DIR.mkdir(mode=0o700, exist_ok=True)
    KEY_PATH.write_bytes(private_pem)
    os.chmod(KEY_PATH, 0o600)
    PUB_PATH.write_text(public_body + "\n")
    set_env_vars(
        ENV_PATH,
        {
            "SNOWFLAKE_PRIVATE_KEY_PATH": str(KEY_PATH),
            "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": passphrase,
        },
    )

    print(f"Private key: {KEY_PATH} (encrypted; passphrase saved in .env)")
    print("Paste this line over step 5's ALTER USER line in setup_snowflake.sql:\n")
    print(f"ALTER USER SVC_C360_LOADER SET RSA_PUBLIC_KEY = '{public_body}';")
    return 0


if __name__ == "__main__":
    sys.exit(main())
