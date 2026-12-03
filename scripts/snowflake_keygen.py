"""Generate a Snowflake service user's key pair.

Two service users, one key each, so a leaked key exposes one job only:
  --user loader  SVC_C360_LOADER (ingestion, Phase 2) -> ~/.snowflake/c360_loader_key.p8
  --user dbt     SVC_C360_DBT    (dbt, Phase 4)       -> ~/.snowflake/c360_dbt_key.p8

- Private key: RSA 2048, PKCS#8, encrypted with a random passphrase, written outside the
  repo, readable only by you.
- Passphrase and key path: written straight into .env, never printed.
- Public key: printed (it isn't secret) as the ALTER USER line for the user's setup script.

Why a key pair: Snowflake stores only the public key. Signing in proves possession of the
private key, which never leaves this machine, so there's no shared password to leak or
rotate on Snowflake's side.

Run:  uv run python -m scripts.snowflake_keygen [--user loader|dbt] [--force]
"""

from __future__ import annotations

import argparse
import os
import secrets
import sys
from dataclasses import dataclass
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from generators.config import REPO_ROOT

KEY_DIR = Path.home() / ".snowflake"
ENV_PATH = REPO_ROOT / ".env"


@dataclass(frozen=True)
class ServiceUser:
    name: str  # Snowflake user
    key_stem: str  # file name of the key pair in KEY_DIR, without extension
    env_prefix: str  # .env variables: <prefix>PRIVATE_KEY_PATH, <prefix>PRIVATE_KEY_PASSPHRASE
    setup_script: str  # where the printed ALTER USER line goes
    extra_env: tuple[tuple[str, str], ...] = ()  # non-secret names, also written to .env

    @property
    def key_path(self) -> Path:
        return KEY_DIR / f"{self.key_stem}.p8"

    @property
    def pub_path(self) -> Path:
        return KEY_DIR / f"{self.key_stem}.pub"


USERS = {
    "loader": ServiceUser(
        "SVC_C360_LOADER", "c360_loader_key", "SNOWFLAKE_", "ingestion/sql/setup_snowflake.sql"
    ),
    "dbt": ServiceUser(
        "SVC_C360_DBT",
        "c360_dbt_key",
        "SNOWFLAKE_DBT_",
        "dbt/sql/setup_snowflake_dbt.sql",
        (("SNOWFLAKE_DBT_USER", "SVC_C360_DBT"), ("SNOWFLAKE_DBT_ROLE", "C360_TRANSFORMER")),
    ),
}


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
    parser.add_argument("--user", choices=sorted(USERS), default="loader")
    parser.add_argument("--force", action="store_true", help="replace an existing key")
    args = parser.parse_args(argv)
    user = USERS[args.user]

    if user.key_path.exists() and not args.force:
        print(f"{user.key_path} already exists. Use --force to replace it (then update Snowflake).")
        return 1
    passphrase = secrets.token_urlsafe(32)
    private_pem, public_body = generate(passphrase)

    KEY_DIR.mkdir(mode=0o700, exist_ok=True)
    user.key_path.write_bytes(private_pem)
    os.chmod(user.key_path, 0o600)
    user.pub_path.write_text(public_body + "\n")
    set_env_vars(
        ENV_PATH,
        {
            **dict(user.extra_env),
            f"{user.env_prefix}PRIVATE_KEY_PATH": str(user.key_path),
            f"{user.env_prefix}PRIVATE_KEY_PASSPHRASE": passphrase,
        },
    )

    print(f"Private key: {user.key_path} (encrypted; passphrase saved in .env)")
    print(f"Paste this line over the ALTER USER ... RSA_PUBLIC_KEY line in {user.setup_script}:\n")
    print(f"ALTER USER {user.name} SET RSA_PUBLIC_KEY = '{public_body}';")
    return 0


if __name__ == "__main__":
    sys.exit(main())
