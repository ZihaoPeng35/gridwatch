"""Databricks job entry point for the live pipeline (spark_python_task, serverless).

--root      the bundle's files folder (${workspace.file_path}); put on sys.path so the
            shared `lake` and `ingest` packages import exactly as they do locally
--catalog   Unity Catalog catalog (Free Edition: workspace)
--streams   comma list of stream names to run (default: all)
"""

import argparse
import sys


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--root", required=True)
    p.add_argument("--catalog", default="workspace")
    p.add_argument("--prefix", default="gridwatch")
    p.add_argument("--streams", default="")
    p.add_argument("--gold-hours", type=int, default=72)
    p.add_argument("--no-export", action="store_true")
    args = p.parse_args(argv)
    sys.path.insert(0, args.root)

    from pyspark.sql import SparkSession

    from streaming.pipeline import run

    spark = SparkSession.builder.getOrCreate()
    try:
        from pyspark.dbutils import DBUtils

        dbutils = DBUtils(spark)
    except Exception:  # local runs
        dbutils = None
    only = {s for s in args.streams.split(",") if s} or None
    run(
        spark,
        catalog=args.catalog,
        prefix=args.prefix,
        streams=only,
        gold_hours=args.gold_hours,
        export=not args.no_export,
        dbutils=dbutils,
    )
    return 0


if __name__ == "__main__":
    # No sys.exit(): on Databricks serverless even SystemExit(0) marks the task as failed.
    # Failures raise, which fails the task as it should.
    main()
