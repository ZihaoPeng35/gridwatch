"""Apply the GridWatch Snowflake SQL files in order (models/snowflake/NN_*.sql).

    python models/snowflake/deploy.py render-bootstrap --out data/snowflake_bootstrap.sql
    python models/snowflake/deploy.py apply --dry-run --var BUCKET=my-bucket
    python models/snowflake/deploy.py apply                    # 01..06 + 90 as GRIDWATCH_LOADER
    python models/snowflake/deploy.py apply --files 04,05      # a subset, by file prefix
    python models/snowflake/deploy.py apply --files 99         # teardown (suspend)

Why a custom splitter: Snowflake Scripting bodies (`$$ ... $$`) contain semicolons, and string
literals or comments may too. The connector executes one statement per call, so we split on `;`
only outside quotes, comments and dollar-quoted blocks.

Template variables `{{NAME}}` come from `--var NAME=value`, then env `GRIDWATCH_NAME`, then the
defaults below. Rendering fails if any placeholder is left unresolved.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Iterable, Mapping
from pathlib import Path

SQL_DIR = Path(__file__).resolve().parent
REPO_ROOT = SQL_DIR.parents[1]
PLACEHOLDER = re.compile(r"\{\{\s*([A-Z][A-Z0-9_]*)\s*\}\}")
DEFAULTS = {"TASK_SCHEDULE": "15 MINUTE", "CREDIT_QUOTA": "50"}
# Files `apply` runs when --files is not given: everything except bootstrap (00, ACCOUNTADMIN)
# and teardown (99).
DEFAULT_PREFIXES = ("01", "02", "03", "04", "05", "06", "90")
KEY_DIR = Path.home() / ".snowflake"
PUBLIC_KEYS = {"LOADER_PUBLIC_KEY": "gridwatch_loader.pub", "RO_PUBLIC_KEY": "gridwatch_ro.pub"}
BUCKET_RE = re.compile(r"[a-z0-9][a-z0-9._-]{1,220}[a-z0-9]")


# --------------------------------------------------------------------------- splitting
def split_statements(sql: str) -> list[str]:
    """Split a Snowflake script on top-level semicolons.

    Semicolons inside '...' strings (with '' and backslash escapes), "..." identifiers,
    -- line comments, /* */ block comments and $$ ... $$ blocks do not split. Statements that
    contain only comments/whitespace are dropped.
    """
    out: list[str] = []
    buf: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        two = sql[i : i + 2]
        if two == "$$":
            end = sql.find("$$", i + 2)
            end = n if end < 0 else end + 2
            buf.append(sql[i:end])
            i = end
        elif ch == "'":
            j = i + 1
            while j < n:
                if sql[j] == "\\":
                    j += 2
                    continue
                if sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                        continue
                    break
                j += 1
            buf.append(sql[i : j + 1])
            i = j + 1
        elif ch == '"':
            j = sql.find('"', i + 1)
            j = n - 1 if j < 0 else j
            buf.append(sql[i : j + 1])
            i = j + 1
        elif two == "--":
            j = sql.find("\n", i)
            j = n if j < 0 else j
            buf.append(sql[i:j])
            i = j
        elif two == "/*":
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            buf.append(sql[i:j])
            i = j
        elif ch == ";":
            out.append("".join(buf))
            buf = []
            i += 1
        else:
            buf.append(ch)
            i += 1
    out.append("".join(buf))
    return [s.strip() for s in out if strip_comments(s).strip()]


def strip_comments(stmt: str) -> str:
    """Remove -- and /* */ comments outside strings (used to detect empty statements)."""
    no_block = re.sub(r"/\*.*?\*/", " ", stmt, flags=re.S)
    return "\n".join(_cut_line_comment(line) for line in no_block.splitlines())


def _cut_line_comment(line: str) -> str:
    in_str = False
    for k, ch in enumerate(line):
        if ch == "'":
            in_str = not in_str
        elif not in_str and line.startswith("--", k):
            return line[:k]
    return line


# --------------------------------------------------------------------------- templating
def placeholders(text: str) -> set[str]:
    return set(PLACEHOLDER.findall(text))


def resolve_vars(
    cli: Mapping[str, str] | None = None,
    env: Mapping[str, str] | None = None,
    names: Iterable[str] = (),
) -> dict[str, str]:
    """Defaults < env GRIDWATCH_<NAME> < --var NAME=value."""
    env = os.environ if env is None else env
    values = dict(DEFAULTS)
    for name in set(names) | set(DEFAULTS):
        if env.get(f"GRIDWATCH_{name}"):
            values[name] = env[f"GRIDWATCH_{name}"]
    values.update(cli or {})
    return values


def render(text: str, values: Mapping[str, str]) -> str:
    missing = sorted(placeholders(text) - set(values))
    if missing:
        raise KeyError(
            f"unresolved template variables: {', '.join(missing)} "
            "(pass --var NAME=value or set env GRIDWATCH_NAME)"
        )
    used = placeholders(text)
    for name in used:
        value = values[name]
        if name == "BUCKET" and not BUCKET_RE.fullmatch(value):
            raise ValueError(f"BUCKET={value!r} is not a valid GCS bucket name")
        if "'" in value or "$$" in value:
            raise ValueError(f"{name} must not contain a single quote or $$")
    return PLACEHOLDER.sub(lambda m: values[m.group(1)], text)


def public_key_body(path: Path) -> str:
    """The base64 body of a PEM public key, without BEGIN/END lines, as one line."""
    lines = path.read_text(encoding="ascii").strip().splitlines()
    if lines and "PRIVATE KEY" in lines[0]:
        raise ValueError(f"{path} is a PRIVATE key; pass the .pub file")
    body = "".join(line.strip() for line in lines if not line.startswith("-----"))
    if not re.fullmatch(r"[A-Za-z0-9+/=]{200,}", body):
        raise ValueError(f"{path} does not look like a PEM public key")
    return body


# --------------------------------------------------------------------------- files
def sql_files(prefixes: Iterable[str] | None = None, sql_dir: Path = SQL_DIR) -> list[Path]:
    files = sorted(sql_dir.glob("[0-9][0-9]_*.sql"))
    prefixes = list(DEFAULT_PREFIXES if prefixes is None else prefixes)
    prefixes = [p.strip() for p in prefixes if p.strip()]
    if prefixes == ["all"]:
        return files
    chosen = [f for f in files if f.name[:2] in prefixes]
    unknown = set(prefixes) - {f.name[:2] for f in chosen}
    if unknown:
        raise FileNotFoundError(f"no SQL file with prefix {', '.join(sorted(unknown))}")
    return chosen


def rendered_statements(files: list[Path], values: Mapping[str, str]) -> list[tuple[Path, str]]:
    out = []
    for f in files:
        text = render(f.read_text(encoding="utf-8"), values)
        out.extend((f, stmt) for stmt in split_statements(text))
    return out


def first_line(stmt: str) -> str:
    for line in strip_comments(stmt).splitlines():
        if line.strip():
            return line.strip()[:100]
    return ""


# --------------------------------------------------------------------------- commands
def bootstrap_values(args) -> dict[str, str]:
    key_dir = Path(args.key_dir).expanduser()
    values = resolve_vars(_parse_vars(args.var))
    overrides = {"LOADER_PUBLIC_KEY": args.loader_pub, "RO_PUBLIC_KEY": args.ro_pub}
    for var, fname in PUBLIC_KEYS.items():
        if var not in values:
            values[var] = public_key_body(Path(overrides[var] or key_dir / fname).expanduser())
    return values


def cmd_render_bootstrap(args) -> int:
    values = bootstrap_values(args)
    text = render((SQL_DIR / "00_bootstrap.sql").read_text(encoding="utf-8"), values)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8")
    print(
        f"wrote {out} ({len(split_statements(text))} statements). Paste it into a Snowsight "
        "worksheet, set the role to ACCOUNTADMIN and Run All."
    )
    return 0


def cmd_apply(args) -> int:
    files = sql_files(args.files.split(",") if args.files else None)
    names = set().union(*(placeholders(f.read_text(encoding="utf-8")) for f in files))
    values = resolve_vars(_parse_vars(args.var), names=names)
    if any(f.name.startswith("00") for f in files) and not args.dry_run:
        print("note: 00_bootstrap.sql needs ACCOUNTADMIN; prefer `render-bootstrap` + Snowsight")
    stmts = rendered_statements(files, values)
    if args.dry_run:
        current = None
        for f, stmt in stmts:
            if f != current:
                print(f"-- ===== {f.name}")
                current = f
            print(stmt + ";\n")
        print(f"-- {len(stmts)} statements from {len(files)} files (dry run, nothing executed)")
        return 0

    sys.path.insert(0, str(SQL_DIR))
    from connect import connect  # local import: dry runs and tests need no connector

    conn = connect(args.connection, role=args.role)
    failures = 0
    try:
        cur = conn.cursor()
        for k, (f, stmt) in enumerate(stmts, 1):
            print(f"[{k}/{len(stmts)}] {f.name}: {first_line(stmt)}")
            try:
                cur.execute(stmt)
            except Exception as exc:  # report file + statement, then stop (or continue)
                failures += 1
                print(f"    ERROR: {exc}", file=sys.stderr)
                if not args.continue_on_error:
                    return 1
                continue
            verb = first_line(stmt).split(" ", 1)[0].upper()
            if verb in ("SHOW", "DESC", "DESCRIBE", "CALL", "SELECT", "LIST"):
                cols = [d[0] for d in cur.description or []]
                for row in cur.fetchmany(25):
                    print("    " + " | ".join(f"{c}={v}" for c, v in zip(cols, row, strict=False)))
    finally:
        conn.close()
    return 1 if failures else 0


def _parse_vars(pairs: list[str] | None) -> dict[str, str]:
    out = {}
    for pair in pairs or []:
        if "=" not in pair:
            raise SystemExit(f"--var expects NAME=value, got {pair!r}")
        k, v = pair.split("=", 1)
        out[k.strip().upper()] = v.strip()
    return out


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Apply GridWatch Snowflake SQL files.")
    sub = p.add_subparsers(dest="command", required=True)
    a = sub.add_parser("apply", help="render and execute SQL files (default command)")
    a.add_argument("--files", help="comma-separated prefixes, e.g. 02,03 (or 'all')")
    a.add_argument("--dry-run", action="store_true", help="print the rendered SQL only")
    a.add_argument("--var", action="append", help="template variable NAME=value")
    a.add_argument(
        "--connection",
        help="name in ~/.snowflake/connections.toml or config.toml "
        "(default: env SNOWFLAKE_CONNECTION, else 'gridwatch', else SNOWFLAKE_* env vars)",
    )
    a.add_argument("--role", help="override the connection's role")
    a.add_argument("--continue-on-error", action="store_true")
    a.set_defaults(func=cmd_apply)
    b = sub.add_parser("render-bootstrap", help="write 00_bootstrap.sql with public keys filled")
    b.add_argument("--out", default=str(REPO_ROOT / "data" / "snowflake_bootstrap.sql"))
    b.add_argument("--key-dir", default=str(KEY_DIR), help="where the .pub files are")
    b.add_argument("--loader-pub", help="loader public key path (default gridwatch_loader.pub)")
    b.add_argument("--ro-pub", help="read-only public key path (default gridwatch_ro.pub)")
    b.add_argument("--var", action="append", help="template variable NAME=value")
    b.set_defaults(func=cmd_render_bootstrap)
    return p


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0].startswith("-") and argv[0] not in ("-h", "--help"):
        argv.insert(0, "apply")  # `deploy.py --dry-run` == `deploy.py apply --dry-run`
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except (KeyError, ValueError, FileNotFoundError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
