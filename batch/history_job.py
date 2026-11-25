"""Databricks job entry point for the history batch (spark_python_task, serverless).

--root      the bundle's files folder (${workspace.file_path}); put on sys.path so `lake`,
            `ingest`, `streaming` and `batch` import exactly as they do locally
--catalog   Unity Catalog catalog (Free Edition: workspace)
--steps     comma list of: bronze, silver, gold, export, eda   (default: bronze,silver)
--sources   comma list of batch.history.SOURCES names (default: all), for bronze/silver
--from/--to YYYY-MM month range of landed files (bronze/silver) or Gold years (gold)
--max-chunks  stop each source after N chunks with work (keeps a run under usage limits)
--gold-tables comma list for the gold step (default: all, in dependency order)
--export-tables comma list for the export step

Every step is resumable: re-running with the same arguments skips what is done.
No sys.exit(): on serverless even SystemExit(0) marks the task failed. Exceptions fail it.
"""

import argparse
import json
import sys
import time


def parse_args(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--prefix", default="gridwatch")
    p.add_argument("--steps", default="bronze,silver")
    p.add_argument("--sources", default="")
    p.add_argument("--from", dest="start", default="")
    p.add_argument("--to", dest="end", default="")
    p.add_argument("--max-chunks", type=int, default=0)
    p.add_argument("--gold-tables", default="")
    p.add_argument("--export-tables", default="")
    return p.parse_args(argv)


def _csv(value: str) -> list[str]:
    return [v.strip() for v in value.split(",") if v.strip()]


def main(argv=None) -> dict:
    args = parse_args(argv)
    sys.path.insert(0, args.root)

    from pyspark.sql import SparkSession

    from batch import eda, history

    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        from pyspark.dbutils import DBUtils

        dbutils = DBUtils(spark)
    except Exception:  # local runs
        dbutils = None

    t0 = time.monotonic()
    steps = set(_csv(args.steps))
    unknown = steps - {"bronze", "silver", "gold", "export", "eda"}
    if unknown:
        raise ValueError(f"unknown steps {sorted(unknown)}")
    job = history.HistoryBatch(spark, catalog=args.catalog, prefix=args.prefix, dbutils=dbutils)
    job.setup()
    summary: dict = {"event": "gridwatch_batch_run", "run_id": job.run_id, "steps": sorted(steps)}

    if steps & {"bronze", "silver"}:
        names = _csv(args.sources) or list(history.SOURCES)
        bad = set(names) - set(history.SOURCES)
        if bad:
            raise ValueError(f"unknown sources {sorted(bad)}; known: {list(history.SOURCES)}")
        summary["chunks"] = {}
        for name in names:
            done = job.run_source(
                history.SOURCES[name], steps, args.start or None, args.end or None,
                args.max_chunks,
            )  # fmt: skip
            summary["chunks"][name] = [ch for ch, _ in done]
    if "gold" in steps:
        first = int(args.start[:4]) if args.start else None
        last = int(args.end[:4]) if args.end else None
        tables = _csv(args.gold_tables) or list(history.GOLD_ORDER)
        summary["gold"] = job.build_gold(tables, first, last)
    if "export" in steps:
        tables = _csv(args.export_tables) or list(history.EXPORT_DEFAULT)
        summary["exports"] = [(m["table"], m["rows"]) for m in job.export(tables)]
    if "eda" in steps:
        summary["eda"] = eda.run(spark, catalog=args.catalog, prefix=args.prefix)
    summary["seconds"] = round(time.monotonic() - t0, 1)
    print(json.dumps(summary, default=str), flush=True)
    return summary


if __name__ == "__main__":
    main()
