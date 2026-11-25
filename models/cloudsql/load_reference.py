"""Load the reference CSVs (models/reference/) into Cloud SQL through the ref.upsert_* functions.

    python -m models.cloudsql.load_reference --apply-ddl   # schema, functions, views; then load
    python -m models.cloudsql.load_reference               # load only
    python -m models.cloudsql.load_reference --price-nodes nodes.csv  # also seed ref.price_node

Connection: see models/cloudsql/db.py (GRIDWATCH_PG_* environment variables).

Idempotency: every row goes through an SCD2 upsert whose as_of is the row's own valid_from, so a
re-run finds the covering version unchanged and writes nothing. Each table loads in one
transaction: a failure rolls the whole table back, and the deferred "weights sum to 1" check runs
once at COMMIT.
"""

from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from models.cloudsql import db

REF_DIR = Path(__file__).resolve().parents[1] / "reference"


def read_csv(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8-sig") as f:
        return [{k: (v or "").strip() for k, v in r.items()} for r in csv.DictReader(f)]


def ts(value: str) -> datetime:
    """ISO timestamp ('...Z', '+00:00' or naive = UTC) or date -> aware UTC datetime."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def boolean(value: str) -> bool:
    v = value.strip().lower()
    if v not in {"true", "false", "1", "0", "t", "f", "yes", "no"}:
        raise ValueError(f"not a boolean: {value!r}")
    return v in {"true", "1", "t", "yes"}


def _call(cur, sql: str, params: tuple) -> str:
    cur.execute(sql, params)
    return cur.fetchone()[0]


def load_balancing_authority(cur, rows: list[dict]) -> Counter:
    c = Counter()
    for r in sorted(rows, key=lambda r: (r["ba_code"], r["valid_from"])):
        c[
            _call(
                cur,
                "SELECT ref.upsert_balancing_authority(%s::text, %s::text, %s::text, %s::text,"
                " %s::boolean, %s::boolean, %s::text, %s::timestamptz)",
                (
                    r["ba_code"],
                    r["ba_name"],
                    r["region_code"],
                    r["time_zone"],
                    boolean(r["publishes_forecast"]),
                    boolean(r["is_region"]),
                    r["source"],
                    ts(r["valid_from"]),
                ),
            )
        ] += 1
        if r.get("valid_to"):  # retired: close the version without a successor
            res = _call(
                cur,
                "SELECT ref.retire_balancing_authority(%s::text, %s::timestamptz)",
                (r["ba_code"], ts(r["valid_to"])),
            )
            c["closed" if res == "closed" else "retire_unchanged"] += 1
    return c


def load_nyiso_zone(cur, rows: list[dict]) -> Counter:
    c = Counter()
    for r in sorted(rows, key=lambda r: (int(r["ptid"]), r["valid_from"])):
        c[
            _call(
                cur,
                "SELECT ref.upsert_nyiso_zone(%s::int, %s::text, %s::text, %s::timestamptz)",
                (int(r["ptid"]), r["zone_name"], r["isolf_name"], ts(r["valid_from"])),
            )
        ] += 1
    return c


def load_weather_point(cur, rows: list[dict]) -> Counter:
    c = Counter()
    for r in rows:
        c[
            _call(
                cur,
                "SELECT ref.upsert_weather_point(%s::text, %s::text, %s::text,"
                " %s::float8, %s::float8, %s::text)",
                (
                    r["point_id"],
                    r["place_name"],
                    r["state"],
                    float(r["lat"]),
                    float(r["lon"]),
                    r["census_geoid"],
                ),
            )
        ] += 1
    return c


def load_ba_weather_weight(cur, rows: list[dict]) -> Counter:
    """One group per valid_from (= one Census vintage). Within a group: upsert every row, then
    close the BA's points that the vintage no longer lists, at the same instant."""
    c = Counter()
    groups: dict[str, list[dict]] = {}
    for r in rows:
        groups.setdefault(r["valid_from"], []).append(r)
    for valid_from in sorted(groups, key=ts):
        as_of = ts(valid_from)
        group = groups[valid_from]
        for r in sorted(group, key=lambda r: (r["ba_code"], r["point_id"])):
            c[
                _call(
                    cur,
                    "SELECT ref.upsert_ba_weather_weight(%s::text, %s::text, %s::bigint,"
                    " %s::numeric, %s::int, %s::timestamptz)",
                    (
                        r["ba_code"],
                        r["point_id"],
                        int(r["population"]),
                        r["weight"],  # as text -> numeric, no float rounding
                        int(r["census_vintage"]),
                        as_of,
                    ),
                )
            ] += 1
        listed = {(r["ba_code"], r["point_id"]) for r in group}
        bas = sorted({ba for ba, _ in listed})
        cur.execute(
            "SELECT ba_code, point_id FROM ref.ba_weather_weight"
            " WHERE ba_code = ANY(%s::text[]) AND is_current"
            " AND valid_from <= %s::timestamptz AND %s::timestamptz < valid_to",
            (bas, as_of, as_of),
        )
        for ba, point in cur.fetchall():
            if (ba, point) not in listed:
                res = _call(
                    cur,
                    "SELECT ref.retire_ba_weather_weight(%s::text, %s::text, %s::timestamptz)",
                    (ba, point, as_of),
                )
                c["closed" if res == "closed" else "retire_unchanged"] += 1
    return c


def load_price_node(cur, rows: list[dict], as_of: datetime) -> Counter:
    """Seed from the lakehouse node list (ptid,node_name,level[,valid_from][,valid_to]).

    Rows of one ptid are applied in valid_from order (a rename = a new version); a non-empty
    valid_to retires the node (no longer published), closing its last version.
    """
    c = Counter()
    for r in sorted(rows, key=lambda r: (int(r["ptid"]), r.get("valid_from") or "")):
        when = ts(r["valid_from"]) if r.get("valid_from") else as_of
        c[
            _call(
                cur,
                "SELECT ref.upsert_price_node(%s::int, %s::text, %s::text, %s::timestamptz)",
                (int(r["ptid"]), r["node_name"], r["level"], when),
            )
        ] += 1
        if r.get("valid_to"):
            res = _call(
                cur,
                "SELECT ref.retire_price_node(%s::int, %s::timestamptz)",
                (int(r["ptid"]), ts(r["valid_to"])),
            )
            c["closed" if res == "closed" else "retire_unchanged"] += 1
    return c


def run_table(conn, name: str, fn, *args) -> Counter:
    cur = conn.cursor()
    try:
        counts = fn(cur, *args)
        conn.commit()  # the deferred weight-sum trigger fires here
    except Exception:
        conn.rollback()
        raise
    return counts


def summarize(name: str, c: Counter) -> str:
    closed = c.get("changed", 0) + c.get("closed", 0)
    parts = [
        f"inserted={c.get('inserted', 0) + c.get('changed', 0)}",
        f"closed={closed}",
        f"unchanged={c.get('unchanged', 0)}",
    ]
    for k in ("corrected", "updated"):
        if c.get(k):
            parts.append(f"{k}={c[k]}")
    return f"{name:22s} " + " ".join(parts) + f"  {dict(c)}"


def load_all(conn, ref_dir: Path = REF_DIR, price_nodes: Path | None = None) -> dict[str, Counter]:
    plan = [
        ("balancing_authority", load_balancing_authority, ref_dir / "balancing_authority.csv"),
        ("nyiso_zone", load_nyiso_zone, ref_dir / "nyiso_zone.csv"),
        ("weather_point", load_weather_point, ref_dir / "weather_point.csv"),
        ("ba_weather_weight", load_ba_weather_weight, ref_dir / "ba_weather_weight.csv"),
    ]
    out = {}
    for name, fn, path in plan:
        out[name] = run_table(conn, name, fn, read_csv(path))
    if price_nodes:
        now = datetime.now(UTC)
        out["price_node"] = run_table(
            conn, "price_node", load_price_node, read_csv(price_nodes), now
        )
    return out


def validation(conn) -> list[tuple[str, int]]:
    cur = conn.cursor()
    cur.execute("SELECT check_name, violations FROM ref.v_validation ORDER BY check_name")
    rows = [(n, int(v)) for n, v in cur.fetchall()]
    conn.commit()
    return rows


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Load reference CSVs into Cloud SQL (ref schema)")
    p.add_argument("--apply-ddl", action="store_true", help="run 001-003 SQL files first")
    p.add_argument("--ddl-only", action="store_true", help="apply the DDL and stop")
    p.add_argument("--ref-dir", type=Path, default=REF_DIR)
    p.add_argument("--price-nodes", type=Path, help="CSV with ptid,node_name,level[,valid_from]")
    a = p.parse_args(argv)

    conn = db.connect()
    try:
        if a.apply_ddl or a.ddl_only:
            print("applied " + ", ".join(db.apply_ddl(conn)))
            if a.ddl_only:
                return 0
        for name, c in load_all(conn, a.ref_dir, a.price_nodes).items():
            print(summarize(name, c))
        failed = 0
        for check, violations in validation(conn):
            print(f"check {check:38s} {'ok' if violations == 0 else f'FAIL ({violations})'}")
            failed += violations != 0
        return 1 if failed else 0
    finally:
        db.close(conn)


if __name__ == "__main__":
    sys.exit(main())
