"""Generate an RSA key pair for a GridWatch Snowflake service user.

    python models/snowflake/keypair.py --user GRIDWATCH_LOADER_SVC --name gridwatch_loader
    python models/snowflake/keypair.py --user GRIDWATCH_RO_SVC --name gridwatch_ro

Writes ~/.snowflake/{name}.p8 (PKCS#8 private key) and {name}.pub (public key) and prints the
`ALTER USER ... SET RSA_PUBLIC_KEY = '...'` statement plus the key fingerprint. The private key
never goes into the repo: the script refuses any path inside it. If env
SNOWFLAKE_PRIVATE_KEY_PASSPHRASE is set, the private key is encrypted with it.

Key rotation without downtime: generate a new pair with `--slot 2`, set RSA_PUBLIC_KEY_2, switch
clients, then `ALTER USER ... UNSET RSA_PUBLIC_KEY`.
"""

from __future__ import annotations

import argparse
import base64
import contextlib
import hashlib
import os
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def generate(passphrase: str | None = None) -> tuple[bytes, bytes]:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    enc = (
        serialization.BestAvailableEncryption(passphrase.encode())
        if passphrase
        else serialization.NoEncryption()
    )
    private_pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, enc
    )
    public_pem = key.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return private_pem, public_pem


def public_body(public_pem: bytes) -> str:
    lines = public_pem.decode("ascii").strip().splitlines()
    return "".join(line for line in lines if not line.startswith("-----"))


def fingerprint(public_pem: bytes) -> str:
    """SHA256:<base64>, the value DESC USER shows as RSA_PUBLIC_KEY_FP."""
    der = base64.b64decode(public_body(public_pem))
    return "SHA256:" + base64.b64encode(hashlib.sha256(der).digest()).decode()


def alter_user_sql(user: str, public_pem: bytes, slot: int = 1) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_$]*", user):
        raise ValueError(f"unexpected user name {user!r}")
    prop = "RSA_PUBLIC_KEY" if slot == 1 else f"RSA_PUBLIC_KEY_{slot}"
    return f"ALTER USER {user} SET {prop} = '{public_body(public_pem)}';"


def _inside_repo(path: Path) -> bool:
    try:
        path.resolve().relative_to(REPO_ROOT)
        return True
    except ValueError:
        return False


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--user", required=True, help="Snowflake user, e.g. GRIDWATCH_LOADER_SVC")
    p.add_argument("--name", required=True, help="file stem, e.g. gridwatch_loader")
    p.add_argument("--dir", default=str(Path.home() / ".snowflake"))
    p.add_argument("--slot", type=int, choices=(1, 2), default=1)
    p.add_argument("--force", action="store_true", help="overwrite an existing key pair")
    args = p.parse_args(argv)

    out_dir = Path(args.dir).expanduser()
    if _inside_repo(out_dir):
        print(f"refusing to write keys inside the repo ({out_dir})", file=sys.stderr)
        return 2
    priv, pub = out_dir / f"{args.name}.p8", out_dir / f"{args.name}.pub"
    if (priv.exists() or pub.exists()) and not args.force:
        print(f"{priv} or {pub} exists; use --force to replace it", file=sys.stderr)
        return 2
    out_dir.mkdir(parents=True, exist_ok=True)
    private_pem, public_pem = generate(os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"))
    priv.write_bytes(private_pem)
    pub.write_bytes(public_pem)
    with contextlib.suppress(OSError):  # no-op on Windows; the profile ACL protects it there
        os.chmod(priv, 0o600)
    print(f"private key: {priv}  (keep it here; never commit or paste it)")
    print(f"public key:  {pub}")
    print(f"fingerprint: {fingerprint(public_pem)}  (compare with DESC USER {args.user})")
    print("\nRun as ACCOUNTADMIN (or use deploy.py render-bootstrap):\n")
    print(alter_user_sql(args.user, public_pem, args.slot))
    return 0


if __name__ == "__main__":
    sys.exit(main())
