"""Read-only guard for ad-hoc SQL from the MCP tool `run_readonly_sql`.

Defense in depth; the first layer is the Snowflake role GRIDWATCH_RO (SELECT only). This guard
adds a second, so a prompt-injected or confused model cannot even send a write:

1. Parse with sqlglot (Snowflake dialect). Exactly one statement, or it is rejected; so
   `SELECT 1; DROP TABLE x` and `SELECT 1 --\n; DELETE ...` fail.
2. The statement must be a query (SELECT, WITH ... SELECT, UNION/INTERSECT/EXCEPT). Anything
   sqlglot parses as DDL/DML/command (INSERT, MERGE, CREATE, USE, CALL, SHOW, PUT, ...) fails,
   also when nested (e.g. SELECT ... INTO).
3. A token scan rejects write/session keywords anywhere outside string literals, in case the
   parser accepted something it did not fully understand.
4. Only GRIDWATCH objects (DW, OPS schemas or unqualified = the session's GRIDWATCH.DW), and no
   SYSTEM$ functions.
5. The SQL that runs is RE-GENERATED from the parse tree without comments, so nothing hidden in a
   comment reaches Snowflake, and the outer LIMIT is forced to <= the cap.
"""

from __future__ import annotations

import logging

import sqlglot
from sqlglot import exp
from sqlglot.errors import ParseError, TokenError
from sqlglot.tokens import TokenType

MAX_SQL_CHARS = 20_000
DEFAULT_LIMIT = 200
MAX_LIMIT = 1000
ALLOWED_DATABASE = "GRIDWATCH"
ALLOWED_SCHEMAS = {"DW", "OPS"}

_QUERY_TYPES = (exp.Select, exp.Union, exp.Intersect, exp.Except)
_FORBIDDEN_NODES = tuple(
    getattr(exp, n)
    for n in (
        "Insert",
        "Update",
        "Delete",
        "Merge",
        "Create",
        "Drop",
        "Alter",
        "AlterTable",
        "Command",
        "Copy",
        "Grant",
        "Revoke",
        "TruncateTable",
        "Set",
        "Use",
        "Describe",
        "Transaction",
        "Commit",
        "Rollback",
        "Into",
        "LoadData",
        "Pragma",
        "Cache",
        "Uncache",
        "Refresh",
        "Analyze",
        "Kill",
        "Execute",
        "Show",
    )
    if hasattr(exp, n)
)
_FORBIDDEN_WORDS = {
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "CREATE",
    "DROP",
    "ALTER",
    "TRUNCATE",
    "GRANT",
    "REVOKE",
    "USE",
    "CALL",
    "PUT",
    "COPY",
    "REMOVE",
    "RM",
    "EXECUTE",
    "EXEC",
    "SET",
    "UNSET",
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "UNDROP",
    "LIST",
    "SHOW",
    "DESCRIBE",
    "DESC_TABLE",
}
# sqlglot logs "falling back to Command" warnings; the guard reports the reason itself.
logging.getLogger("sqlglot").setLevel(logging.ERROR)

_STRING_TOKENS = {TokenType.STRING, TokenType.NATIONAL_STRING, TokenType.HEREDOC_STRING}


class UnsafeSQL(ValueError):
    """The statement is not a single read-only query over GRIDWATCH. The message says why."""


def _limit_value(tree: exp.Expression) -> int | None:
    lim = tree.args.get("limit")
    if isinstance(lim, exp.Limit) and isinstance(lim.expression, exp.Literal):
        try:
            return int(lim.expression.this)
        except ValueError:
            return None
    return None


def guard(sql: str, limit: int = DEFAULT_LIMIT) -> tuple[str, int]:
    """Return (safe SQL to run, effective row limit). Raises UnsafeSQL."""
    if not isinstance(sql, str) or not sql.strip():
        raise UnsafeSQL("empty SQL")
    if len(sql) > MAX_SQL_CHARS:
        raise UnsafeSQL(f"SQL longer than {MAX_SQL_CHARS} characters")
    try:
        cap = int(limit)
    except (TypeError, ValueError):
        raise UnsafeSQL(f"limit must be a whole number 1..{MAX_LIMIT}") from None
    cap = max(1, min(cap, MAX_LIMIT))

    try:
        tokens = sqlglot.tokenize(sql, read="snowflake")
        statements = [s for s in sqlglot.parse(sql, read="snowflake") if s is not None]
    except (ParseError, TokenError) as e:
        raise UnsafeSQL(f"could not parse the SQL: {str(e).splitlines()[0]}") from None
    if len(statements) != 1:
        raise UnsafeSQL(f"exactly one statement allowed, got {len(statements)}")
    if any(t.token_type == TokenType.SEMICOLON for t in tokens[:-1]):
        raise UnsafeSQL("semicolons are only allowed at the very end")

    for t in tokens:
        if t.token_type in _STRING_TOKENS:
            continue
        word = t.text.upper()
        if word in _FORBIDDEN_WORDS and t.token_type not in (TokenType.VAR, TokenType.IDENTIFIER):
            raise UnsafeSQL(f"keyword {word} is not allowed (read-only SELECT only)")
        if word.startswith("SYSTEM$"):
            raise UnsafeSQL("SYSTEM$ functions are not allowed")

    tree = statements[0]
    if not isinstance(tree, _QUERY_TYPES):
        raise UnsafeSQL(f"only SELECT / WITH queries are allowed, got {tree.key.upper()}")
    for node in tree.walk():
        if isinstance(node, _FORBIDDEN_NODES):
            raise UnsafeSQL(f"{node.key.upper()} is not allowed inside a query")
        if isinstance(node, exp.Anonymous | exp.Func):
            name = (node.name if isinstance(node, exp.Anonymous) else node.sql_name()).upper()
            if name.startswith("SYSTEM$") or name in ("CALL", "EXECUTE"):
                raise UnsafeSQL(f"function {name} is not allowed")

    cte_names = {c.alias_or_name.upper() for c in tree.find_all(exp.CTE)}
    for t in tree.find_all(exp.Table):
        db = (t.args.get("db").name if t.args.get("db") else "").upper()
        catalog = (t.args.get("catalog").name if t.args.get("catalog") else "").upper()
        if not db and not catalog:
            if t.name.upper() in cte_names or isinstance(t.this, exp.Func):
                continue
            continue  # unqualified: resolved in the session schema GRIDWATCH.DW
        if catalog and catalog != ALLOWED_DATABASE:
            raise UnsafeSQL(f"only database {ALLOWED_DATABASE} may be queried, not {catalog}")
        if db not in ALLOWED_SCHEMAS:
            raise UnsafeSQL(f"only schemas {sorted(ALLOWED_SCHEMAS)} may be queried, not {db}")

    current = _limit_value(tree)
    if tree.args.get("limit") is None or current is None or current > cap:
        tree = tree.limit(cap, copy=True)
    effective = min(cap, current) if current is not None else cap
    return tree.sql(dialect="snowflake", comments=False), effective
