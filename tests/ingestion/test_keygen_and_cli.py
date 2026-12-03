from datetime import date

from cryptography.hazmat.primitives import serialization

from ingestion import cli
from ingestion.snowflake_io import RawLoader
from ingestion.windows import Window
from scripts import snowflake_keygen
from tests.ingestion.fakes import FakeConnection


def test_private_key_is_encrypted_and_matches_the_public_key():
    private_pem, public_body = snowflake_keygen.generate("s3cret-passphrase")
    assert b"ENCRYPTED PRIVATE KEY" in private_pem
    key = serialization.load_pem_private_key(private_pem, password=b"s3cret-passphrase")
    der = key.public_key().public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    import base64

    assert base64.b64decode(public_body) == der
    assert "-----" not in public_body


def test_env_update_keeps_other_lines_and_fills_or_appends(tmp_path):
    env = tmp_path / ".env"
    env.write_text("POSTGRES_DB=olist\nSNOWFLAKE_PRIVATE_KEY_PATH=\n# comment\n")
    snowflake_keygen.set_env_vars(
        env, {"SNOWFLAKE_PRIVATE_KEY_PATH": "/k.p8", "SNOWFLAKE_PRIVATE_KEY_PASSPHRASE": "pw"}
    )
    text = env.read_text()
    assert "POSTGRES_DB=olist" in text and "# comment" in text
    assert "SNOWFLAKE_PRIVATE_KEY_PATH=/k.p8" in text
    assert text.count("SNOWFLAKE_PRIVATE_KEY_PATH") == 1
    assert text.rstrip().endswith("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE=pw")
    assert (env.stat().st_mode & 0o777) == 0o600


def test_dbt_user_gets_its_own_key_file_and_env_names(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(snowflake_keygen, "KEY_DIR", tmp_path / "keys")
    env = tmp_path / ".env"
    env.write_text("SNOWFLAKE_PRIVATE_KEY_PATH=/loader.p8\n")
    monkeypatch.setattr(snowflake_keygen, "ENV_PATH", env)

    assert snowflake_keygen.main(["--user", "dbt"]) == 0
    text = env.read_text()
    assert "SNOWFLAKE_PRIVATE_KEY_PATH=/loader.p8" in text  # the loader's key is untouched
    assert f"SNOWFLAKE_DBT_PRIVATE_KEY_PATH={tmp_path / 'keys' / 'c360_dbt_key.p8'}" in text
    assert "SNOWFLAKE_DBT_USER=SVC_C360_DBT" in text
    assert "SNOWFLAKE_DBT_ROLE=C360_TRANSFORMER" in text
    out = capsys.readouterr().out
    assert "ALTER USER SVC_C360_DBT SET RSA_PUBLIC_KEY" in out
    assert "PASSPHRASE" not in out  # the secret never goes to the terminal
    # a second run refuses to overwrite the key
    assert snowflake_keygen.main(["--user", "dbt"]) == 1


def test_recreate_replaces_tables_but_never_the_stage():
    conn = FakeConnection()
    executed = []
    conn.execute_string = lambda sql: executed.append(sql) or []
    cli.init_raw(conn, recreate=True)
    sql = executed[0]
    assert "CREATE TABLE IF NOT EXISTS" not in sql
    assert "CREATE OR REPLACE TABLE POSTGRES_ORDERS" in sql
    assert "CREATE STAGE IF NOT EXISTS LANDING" in sql


def test_marketing_loads_one_window_per_table_and_chunk(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(cli.marketing, "extract", lambda root, table, w: calls.append((table, w)))
    loader = RawLoader(FakeConnection())
    monkeypatch.setattr(loader, "run", lambda job, fn: fn("lid", tmp_path))
    cli.load_marketing(loader, Window(date(2017, 1, 15), date(2017, 3, 1)), "month")
    assert len(calls) == 4 * 2  # 4 tables x (Jan 15-31, Feb)
    assert calls[0] == ("campaigns", Window(date(2017, 1, 15), date(2017, 2, 1)))
