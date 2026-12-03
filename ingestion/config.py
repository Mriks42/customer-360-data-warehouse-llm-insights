"""Connection settings, read from the environment (.env via `uv run --env-file .env`).

Secrets never appear in code or logs. Each settings class reads only its own variables, so
a source can run without the others configured (e.g. Postgres ingestion tests don't need
Salesforce credentials).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set; add it to .env (see .env.example)")
    return value


@dataclass(frozen=True)
class SnowflakeSettings:
    account: str  # account identifier, e.g. "myorg-myaccount"
    user: str
    role: str
    warehouse: str
    database: str
    private_key_path: Path
    private_key_passphrase: str | None
    schema: str = "RAW"
    stage: str = "LANDING"

    @classmethod
    def from_env(cls) -> SnowflakeSettings:
        return cls(
            account=_require("SNOWFLAKE_ACCOUNT"),
            user=_require("SNOWFLAKE_USER"),
            role=_require("SNOWFLAKE_ROLE"),
            warehouse=_require("SNOWFLAKE_WAREHOUSE"),
            database=_require("SNOWFLAKE_DATABASE"),
            private_key_path=Path(_require("SNOWFLAKE_PRIVATE_KEY_PATH")).expanduser(),
            private_key_passphrase=os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE") or None,
        )

    @classmethod
    def dbt_from_env(cls) -> SnowflakeSettings:
        """The dbt service user (SVC_C360_DBT / C360_TRANSFORMER), for scripts that read
        what dbt built. Same account, warehouse and database as the loader."""
        return cls(
            account=_require("SNOWFLAKE_ACCOUNT"),
            user=_require("SNOWFLAKE_DBT_USER"),
            role=_require("SNOWFLAKE_DBT_ROLE"),
            warehouse=_require("SNOWFLAKE_WAREHOUSE"),
            database=_require("SNOWFLAKE_DATABASE"),
            private_key_path=Path(_require("SNOWFLAKE_DBT_PRIVATE_KEY_PATH")).expanduser(),
            private_key_passphrase=os.environ.get("SNOWFLAKE_DBT_PRIVATE_KEY_PASSPHRASE") or None,
            schema="MARTS",
        )


@dataclass(frozen=True)
class HelpdeskSettings:
    url: str
    token: str

    @classmethod
    def from_env(cls) -> HelpdeskSettings:
        return cls(
            url=_require("HELPDESK_API_URL").rstrip("/"), token=_require("HELPDESK_API_TOKEN")
        )


@dataclass(frozen=True)
class SalesforceSettings:
    domain: str  # My Domain without ".salesforce.com", e.g. "myorg-dev-ed.develop.my"
    consumer_key: str
    consumer_secret: str

    @classmethod
    def from_env(cls) -> SalesforceSettings:
        domain = _require("SALESFORCE_DOMAIN").removeprefix("https://")
        return cls(
            domain=domain.removesuffix("/").removesuffix(".salesforce.com"),
            consumer_key=_require("SALESFORCE_CONSUMER_KEY"),
            consumer_secret=_require("SALESFORCE_CONSUMER_SECRET"),
        )


# Public ECB reference rates; no key needed. Overridable for tests or a mirror.
FX_API_URL = (os.environ.get("FX_API_URL") or "https://api.frankfurter.dev/v1").rstrip("/")
