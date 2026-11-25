"""Snowflake connections for GridWatch (deploy.py, tools/reconcile.py).

Resolution order:
1. `connection_name` argument, else env `SNOWFLAKE_CONNECTION` (default "gridwatch"), looked up in
   ~/.snowflake/connections.toml or config.toml -- used if that file defines the name.
2. Otherwise plain environment variables: SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_ROLE,
   SNOWFLAKE_WAREHOUSE and key-pair auth via SNOWFLAKE_PRIVATE_KEY_PATH (+ optional
   SNOWFLAKE_PRIVATE_KEY_PASSPHRASE). SNOWFLAKE_AUTHENTICATOR (e.g. externalbrowser) is a fallback
   for a human admin.

Every session runs in UTC (all GridWatch timestamps are UTC TIMESTAMP_NTZ). No secret is ever
read from or written to the repo.
"""

from __future__ import annotations

import os
import tomllib
from pathlib import Path

DEFAULT_CONNECTION = "gridwatch"
SESSION_PARAMETERS = {"TIMEZONE": "UTC", "QUERY_TAG": "gridwatch"}


def snowflake_home() -> Path:
    return Path(os.environ.get("SNOWFLAKE_HOME", Path.home() / ".snowflake"))


def configured_connections() -> set[str]:
    """Names defined in connections.toml / config.toml (no values are returned)."""
    names: set[str] = set()
    home = snowflake_home()
    for fname, section in (("connections.toml", None), ("config.toml", "connections")):
        path = home / fname
        if not path.is_file():
            continue
        try:
            data = tomllib.loads(path.read_text(encoding="utf-8"))
        except (OSError, tomllib.TOMLDecodeError):
            continue
        table = data.get(section, {}) if section else data
        names.update(k for k, v in table.items() if isinstance(v, dict))
    return names


def load_private_key_der(path: str | Path, passphrase: str | None = None) -> bytes:
    """Read a PEM (PKCS#8) private key and return the DER bytes the connector expects."""
    from cryptography.hazmat.primitives import serialization

    pem = Path(path).expanduser().read_bytes()
    key = serialization.load_pem_private_key(
        pem, password=passphrase.encode() if passphrase else None
    )
    return key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


def env_connect_kwargs(env: dict[str, str] | None = None) -> dict:
    env = dict(os.environ if env is None else env)
    missing = [k for k in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER") if not env.get(k)]
    if missing:
        raise RuntimeError(
            f"No Snowflake connection: set {', '.join(missing)} (or define connection "
            f"'{env.get('SNOWFLAKE_CONNECTION', DEFAULT_CONNECTION)}' in ~/.snowflake/)"
        )
    kwargs: dict = {"account": env["SNOWFLAKE_ACCOUNT"], "user": env["SNOWFLAKE_USER"]}
    for key in ("role", "warehouse", "database", "schema"):
        if env.get(f"SNOWFLAKE_{key.upper()}"):
            kwargs[key] = env[f"SNOWFLAKE_{key.upper()}"]
    if env.get("SNOWFLAKE_PRIVATE_KEY_PATH"):
        kwargs["private_key"] = load_private_key_der(
            env["SNOWFLAKE_PRIVATE_KEY_PATH"], env.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        )
    elif env.get("SNOWFLAKE_AUTHENTICATOR"):
        kwargs["authenticator"] = env["SNOWFLAKE_AUTHENTICATOR"]
    elif env.get("SNOWFLAKE_PASSWORD"):
        kwargs["password"] = env["SNOWFLAKE_PASSWORD"]
    else:
        raise RuntimeError("Set SNOWFLAKE_PRIVATE_KEY_PATH (key-pair) or SNOWFLAKE_AUTHENTICATOR")
    return kwargs


def connect(
    connection_name: str | None = None, role: str | None = None, warehouse: str | None = None
):
    import snowflake.connector

    name = connection_name or os.environ.get("SNOWFLAKE_CONNECTION", DEFAULT_CONNECTION)
    overrides = {k: v for k, v in (("role", role), ("warehouse", warehouse)) if v}
    if name in configured_connections():
        return snowflake.connector.connect(
            connection_name=name, session_parameters=SESSION_PARAMETERS, **overrides
        )
    if connection_name:
        raise RuntimeError(f"Connection '{connection_name}' not found in {snowflake_home()}")
    kwargs = env_connect_kwargs() | overrides
    return snowflake.connector.connect(session_parameters=SESSION_PARAMETERS, **kwargs)
