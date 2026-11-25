"""Silver and Gold table contracts as code (see docs/interfaces.md, "Lakehouse and warehouse
contracts").

Both the live stream (streaming/) and the history backfill (batch/) MERGE into the same Silver
tables through `merge_sql`, so the dedupe and "latest version wins" rules exist exactly once.
Nothing here imports pyspark: the module is unit-tested locally and imported on Databricks.

MERGE rule (why it looks like this):
- Dedupe the incoming batch on the natural key first. A Delta MERGE fails if two source rows
  match one target row, and a single NYISO file can repeat a key.
- Update only when the incoming version is not older (`as_of_utc`) AND a value changed. A
  re-run of the same files is then a no-op (idempotent), and `revision_count` counts real
  revisions, not re-deliveries.
- `null_keeps_target`: for sources that only fill some columns (the EIA API has no imputed or
  net-generation values, the bulk file does), a null never erases a value we already have.
"""

from __future__ import annotations

from dataclasses import dataclass, field

CATALOG = "workspace"
SCHEMA_PREFIX = "gridwatch"
LAYERS = ("bronze", "silver", "gold", "ops")
FINAL_AFTER_HOURS = 72
OUTLIER_ABS_PCT = 0.5
DQ_BIAS_PCT = 0.10
NORM_MIN_HOURS = 20

# Temperature regimes in deg F: regime_key 1..7 with [low, high) bounds.
TEMP_REGIMES = (
    (1, "<20F", None, 20.0),
    (2, "20-35F", 20.0, 35.0),
    (3, "35-50F", 35.0, 50.0),
    (4, "50-65F", 50.0, 65.0),
    (5, "65-80F", 65.0, 80.0),
    (6, "80-90F", 80.0, 90.0),
    (7, ">=90F", 90.0, None),
)

# isolf column names -> pal zone names (pal spelling is canonical in Silver).
ISOLF_TO_ZONE = {
    "Capitl": "CAPITL",
    "Centrl": "CENTRL",
    "Dunwod": "DUNWOD",
    "Genese": "GENESE",
    "Hud Vl": "HUD VL",
    "Longil": "LONGIL",
    "Mhk Vl": "MHK VL",
    "Millwd": "MILLWD",
    "N.Y.C.": "N.Y.C.",
    "North": "NORTH",
    "West": "WEST",
    "NYISO": "NYISO",
}

REVISION_COLUMNS = (
    ("source_file", "STRING"),
    ("as_of_utc", "TIMESTAMP"),
    ("first_seen_utc", "TIMESTAMP"),
    ("last_updated_utc", "TIMESTAMP"),
    ("revision_count", "INT"),
    ("is_final", "BOOLEAN"),
)


def schema(layer: str, catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> str:
    if layer not in LAYERS:
        raise ValueError(f"unknown layer {layer!r}")
    return f"{catalog}.{prefix}_{layer}"


def volume_root(catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> str:
    return f"/Volumes/{catalog}/{prefix}_bronze/landing"


def checkpoint_root(catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> str:
    return f"/Volumes/{catalog}/{prefix}_ops/checkpoints"


@dataclass(frozen=True)
class TableSpec:
    name: str
    layer: str
    keys: tuple[tuple[str, str], ...]
    values: tuple[tuple[str, str], ...]
    event_col: str  # the timestamp that decides is_final
    partition_by: tuple[str, ...] = ()
    null_keeps_target: bool = False
    revision: bool = True  # Silver tables carry the revision columns
    extra: tuple[tuple[str, str], ...] = field(default=())  # non-compared columns (Gold)

    @property
    def key_names(self) -> tuple[str, ...]:
        return tuple(k for k, _ in self.keys)

    @property
    def value_names(self) -> tuple[str, ...]:
        return tuple(v for v, _ in self.values)

    @property
    def columns(self) -> tuple[tuple[str, str], ...]:
        cols = self.keys + self.values + self.extra
        return cols + (REVISION_COLUMNS if self.revision else ())

    def fqn(self, catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> str:
        return f"{schema(self.layer, catalog, prefix)}.{self.name}"

    def ddl(self, catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> str:
        cols = ",\n  ".join(f"{n} {t}" for n, t in self.columns)
        part = f"\nPARTITIONED BY ({', '.join(self.partition_by)})" if self.partition_by else ""
        head = f"CREATE TABLE IF NOT EXISTS {self.fqn(catalog, prefix)}"
        return f"{head} (\n  {cols}\n) USING DELTA{part}"


D, S, T, INT, B, DT = "DOUBLE", "STRING", "TIMESTAMP", "INT", "BOOLEAN", "DATE"

SILVER: dict[str, TableSpec] = {
    s.name: s
    for s in (
        TableSpec(
            "eia_ba_hour",
            "silver",
            keys=(("ba_code", S), ("hour_end_utc", T)),
            values=(
                ("demand_mw", D),
                ("forecast_mw", D),
                ("demand_imputed_mw", D),
                ("net_generation_mw", D),
                ("is_region", B),
                ("source", S),
            ),
            event_col="hour_end_utc",
            null_keeps_target=True,
        ),
        TableSpec(
            "nyiso_load_5min",
            "silver",
            keys=(("ptid", INT), ("interval_utc", T)),
            values=(("zone", S), ("load_mw", D), ("is_on_grid", B)),
            event_col="interval_utc",
        ),
        TableSpec(
            "nyiso_load_forecast_hour",
            "silver",
            keys=(("zone", S), ("hour_start_utc", T), ("issue_date", DT)),
            values=(("load_forecast_mw", D),),
            event_col="hour_start_utc",
        ),
        TableSpec(
            "nyiso_lbmp_5min",
            "silver",
            keys=(("ptid", INT), ("interval_end_utc", T)),
            values=(
                ("name", S),
                ("level", S),
                ("lbmp_usd_mwh", D),
                ("mcl_usd_mwh", D),
                ("mcc_usd_mwh", D),
                ("is_lookahead", B),
            ),
            extra=(("interval_month", S),),
            event_col="interval_end_utc",
            partition_by=("interval_month",),
        ),
        TableSpec(
            "nyiso_dam_lbmp_hour",
            "silver",
            keys=(("ptid", INT), ("hour_start_utc", T)),
            values=(("name", S), ("lbmp_usd_mwh", D), ("mcl_usd_mwh", D), ("mcc_usd_mwh", D)),
            event_col="hour_start_utc",
        ),
        TableSpec(
            "weather_hour",
            "silver",
            keys=(("point_id", S), ("ts_utc", T), ("kind", S)),
            values=(("temp_f", D), ("source", S)),
            event_col="ts_utc",
        ),
    )
}

_HOUR_COLS = (("hour_end_utc", T), ("local_date", DT), ("local_hour", INT), ("season", S))

GOLD: dict[str, TableSpec] = {
    s.name: s
    for s in (
        TableSpec(
            "ba_hour",
            "gold",
            keys=(("ba_code", S), ("hour_start_utc", T)),
            values=(
                *_HOUR_COLS,
                ("demand_mw", D),
                ("forecast_mw", D),
                ("error_mw", D),
                ("abs_pct_error", D),
                ("is_outlier", B),
                ("dq_suspect", B),
                ("temp_actual_f", D),  # NOAA ISD station observation (Q1/Q4 regimes)
                ("temp_forecast_f", D),  # Open-Meteo GFS, issued the day before
                ("temp_era5_f", D),  # ERA5 reanalysis: the gridded "actual" for Q2
                ("temp_error_f", D),  # temp_forecast_f - temp_era5_f (grid vs grid)
                ("regime_key", INT),
                ("revision_count", INT),
                ("source", S),
            ),
            extra=(("updated_utc", T),),
            event_col="hour_start_utc",
            revision=False,
        ),
        TableSpec(
            "nyiso_zone_hour",
            "gold",
            keys=(("zone", S), ("hour_start_utc", T)),
            values=(
                ("ptid", INT),
                *_HOUR_COLS,
                ("actual_mw", D),
                ("n_intervals", INT),
                ("da_forecast_mw", D),
                ("error_mw", D),
                ("abs_pct_error", D),
                ("da_lbmp", D),
                ("rt_lbmp_avg", D),
                ("rt_minus_da", D),
            ),
            extra=(("updated_utc", T),),
            event_col="hour_start_utc",
            revision=False,
        ),
        TableSpec(
            "node_price_hour",
            "gold",
            keys=(("ptid", INT), ("hour_start_utc", T)),
            values=(
                ("name", S),
                ("hour_end_utc", T),
                ("rt_lbmp_avg", D),
                ("rt_mcc_avg", D),
                ("rt_mcl_avg", D),
                ("n_intervals", INT),
            ),
            extra=(("updated_utc", T),),
            event_col="hour_start_utc",
            revision=False,
        ),
        TableSpec(
            "ba_error_norm",
            "gold",
            keys=(("ba_code", S), ("month", INT), ("local_hour", INT), ("regime_key", INT)),
            values=(
                ("n_hours", INT),
                ("p50_abs_pct_error", D),
                ("p90_abs_pct_error", D),
                ("window_start", DT),
                ("window_end", DT),
            ),
            extra=(("updated_utc", T),),
            event_col="window_end",
            revision=False,
        ),
        TableSpec(
            "ba_quality",
            "gold",
            keys=(("ba_code", S),),
            values=(("n_hours", INT), ("bias_pct", D), ("dq_suspect", B)),
            extra=(("updated_utc", T),),
            event_col="updated_utc",
            revision=False,
        ),
        TableSpec(
            "live_alerts",
            "gold",
            keys=(("entity_type", S), ("entity", S), ("hour_start_utc", T)),
            values=(
                ("abs_pct_error", D),
                ("norm_p90", D),
                ("ratio", D),
                ("temp_actual_f", D),
                ("regime_key", INT),
            ),
            extra=(("first_alerted_utc", T), ("updated_utc", T)),
            event_col="hour_start_utc",
            revision=False,
        ),
    )
}

STREAM_BATCHES = TableSpec(
    "stream_batches",
    "ops",
    keys=(("stream", S), ("batch_id", "BIGINT")),
    values=(
        ("processed_utc", T),
        ("rows_in", "BIGINT"),
        ("rows_inserted", "BIGINT"),
        ("rows_updated", "BIGINT"),
        ("max_event_utc", T),
        ("lag_seconds", D),
    ),
    event_col="processed_utc",
    revision=False,
)


def _changed(col: str, spec: TableSpec) -> str:
    src = f"coalesce(s.{col}, t.{col})" if spec.null_keeps_target else f"s.{col}"
    return f"NOT (t.{col} <=> {src})"


def source_columns(spec: TableSpec) -> list[str]:
    """Columns a MERGE source view must provide (plus nothing else is read)."""
    data = [*spec.key_names, *spec.value_names, *(c for c, _ in spec.extra)]
    return [*data, "source_file", "as_of_utc", "row_num"]


def dedupe_sql(source: str, spec: TableSpec) -> str:
    """Latest version per key: highest as_of_utc, then highest row_num."""
    keys = ", ".join(spec.key_names)
    cols = ", ".join(source_columns(spec))
    return (
        f"SELECT {cols} FROM (SELECT {cols}, ROW_NUMBER() OVER (PARTITION BY {keys} "
        f"ORDER BY as_of_utc DESC, row_num DESC) AS _rn FROM {source}) WHERE _rn = 1"
    )


def final_expr(spec: TableSpec, alias: str | None = "s") -> str:
    col = f"{alias}.{spec.event_col}" if alias else spec.event_col
    return f"({col} < current_timestamp() - INTERVAL {FINAL_AFTER_HOURS} HOURS)"


def merge_sql(target: str, source: str, spec: TableSpec, prune: str = "") -> str:
    """MERGE a source view (normalized rows + as_of_utc, row_num, source_file) into Silver.

    `prune` is an extra ON-clause predicate on the target (e.g. a partition IN-list) so a
    5-minute micro-batch does not scan a billion-row table.
    """
    if not spec.revision:
        raise ValueError(f"{spec.name} has no revision columns; use upsert_sql")
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in spec.key_names)
    if prune:
        on = f"{on} AND {prune}"
    compared = spec.value_names
    changed = " OR ".join(_changed(c, spec) for c in compared)
    sets = [
        f"t.{c} = coalesce(s.{c}, t.{c})" if spec.null_keeps_target else f"t.{c} = s.{c}"
        for c in compared
    ]
    sets += [f"t.{c} = s.{c}" for c, _ in spec.extra]
    sets += [
        "t.source_file = s.source_file",
        "t.as_of_utc = s.as_of_utc",
        "t.last_updated_utc = current_timestamp()",
        "t.revision_count = t.revision_count + 1",
        f"t.is_final = {final_expr(spec, 't')}",
    ]
    data_cols = [*spec.key_names, *compared, *(c for c, _ in spec.extra)]
    ins_cols = [*data_cols, "source_file", "as_of_utc", "first_seen_utc", "last_updated_utc"]
    ins_cols += ["revision_count", "is_final"]
    ins_vals = [f"s.{c}" for c in data_cols] + ["s.source_file", "s.as_of_utc"]
    ins_vals += ["current_timestamp()", "current_timestamp()", "0", final_expr(spec)]
    return (
        f"MERGE INTO {target} t\nUSING ({dedupe_sql(source, spec)}) s\nON {on}\n"
        f"WHEN MATCHED AND s.as_of_utc >= t.as_of_utc AND ({changed}) THEN UPDATE SET\n  "
        + ",\n  ".join(sets)
        + f"\nWHEN NOT MATCHED THEN INSERT ({', '.join(ins_cols)})\n"
        + f"  VALUES ({', '.join(ins_vals)})"
    )


def upsert_sql(target: str, source: str, spec: TableSpec, prune: str = "") -> str:
    """Plain keyed upsert for Gold / ops tables (no revision bookkeeping)."""
    on = " AND ".join(f"t.{k} <=> s.{k}" for k in spec.key_names)
    if prune:
        on = f"{on} AND {prune}"
    cols = [c for c, _ in spec.keys + spec.values + spec.extra]
    non_key = [c for c in cols if c not in spec.key_names]
    sets = ", ".join(f"t.{c} = s.{c}" for c in non_key)
    return (
        f"MERGE INTO {target} t USING {source} s ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {sets}\n"
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}) VALUES "
        f"({', '.join('s.' + c for c in cols)})"
    )


def finalize_sql(target: str, spec: TableSpec) -> str:
    """Flip is_final for rows that aged past FINAL_AFTER_HOURS without a new revision."""
    return f"UPDATE {target} SET is_final = true WHERE NOT is_final AND {final_expr(spec, None)}"


def regime_sql(temp_col: str) -> str:
    """SQL CASE mapping a deg F column to regime_key (null stays null)."""
    whens = []
    for key, _label, low, high in TEMP_REGIMES:
        if low is None:
            whens.append(f"WHEN {temp_col} < {high} THEN {key}")
        elif high is None:
            whens.append(f"WHEN {temp_col} >= {low} THEN {key}")
        else:
            whens.append(f"WHEN {temp_col} >= {low} AND {temp_col} < {high} THEN {key}")
    return "CASE " + " ".join(whens) + " END"


def regime_key(temp_f: float | None) -> int | None:
    if temp_f is None:
        return None
    for key, _label, low, high in TEMP_REGIMES:
        if (low is None or temp_f >= low) and (high is None or temp_f < high):
            return key
    return None


def season_sql(date_col: str) -> str:
    return (
        f"CASE WHEN month({date_col}) IN (12, 1, 2) THEN 'winter' "
        f"WHEN month({date_col}) IN (3, 4, 5) THEN 'spring' "
        f"WHEN month({date_col}) IN (6, 7, 8) THEN 'summer' ELSE 'fall' END"
    )


def all_ddl(catalog: str = CATALOG, prefix: str = SCHEMA_PREFIX) -> list[str]:
    stmts = [f"CREATE SCHEMA IF NOT EXISTS {schema(layer, catalog, prefix)}" for layer in LAYERS]
    stmts += [
        f"CREATE VOLUME IF NOT EXISTS {schema('bronze', catalog, prefix)}.landing",
        f"CREATE VOLUME IF NOT EXISTS {schema('ops', catalog, prefix)}.checkpoints",
    ]
    specs = [*SILVER.values(), *GOLD.values(), STREAM_BATCHES]
    stmts += [s.ddl(catalog, prefix) for s in specs]
    return stmts
