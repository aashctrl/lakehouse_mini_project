"""Partitioning experiment: the same gold fact table written four ways, then queried for one month.

Evidence for the partition choice. Output: catalog/partition_experiment.json
The test files go to a temporary folder, never into data/, so the catalog is not affected.
"""
import json
import shutil
import tempfile
import time
from pathlib import Path

import duckdb
from pyspark.sql import functions as F

from .common import log
from .config import CATALOG_DIR, GOLD

EXPERIMENT_FILE = CATALOG_DIR / "partition_experiment.json"

LAYOUTS = [                                  # (label, partition columns)
    ("no partitioning", []),
    ("by year", ["order_year"]),
    ("by year + month (chosen)", ["order_year", "order_month"]),
    ("by year + month + day", ["order_year", "order_month", "order_day"]),
]


def run(spark):
    fact = (spark.read.option("basePath", (GOLD / "fact_order_items").as_posix())
            .parquet((GOLD / "fact_order_items").as_posix())
            .withColumn("order_day", F.dayofmonth("purchase_ts")))
    # the query to time: one month of revenue, for the busiest month in the data
    y, m = (fact.groupBy("order_year", "order_month").count().orderBy(F.desc("count")).first()[:2])
    results = []
    tmp = Path(tempfile.mkdtemp(prefix="partition_exp_"))
    try:
        for label, cols in LAYOUTS:
            folder = tmp / f"layout_{len(results)}"
            t0 = time.perf_counter()
            if cols:
                fact.repartition(*cols).write.partitionBy(*cols).parquet(folder.as_posix())
            else:
                fact.coalesce(1).write.parquet(folder.as_posix())
            write_s = time.perf_counter() - t0

            files = list(folder.rglob("*.parquet"))
            # how many of those files does a "year=Y, month=M" query have to open?
            wanted = {"order_year": y, "order_month": m}
            opened = [f for f in files if all(
                (f"{c}=" not in str(f.parent)) or (f"{c}={wanted[c]}" in f.parts) for c in wanted)]

            glob = f"{folder.as_posix()}/**/*.parquet"
            con = duckdb.connect()
            sql = (f"SELECT sum(price) FROM read_parquet('{glob}', hive_partitioning=true) "
                   f"WHERE order_year = {y} AND order_month = {m}")
            con.execute(sql).fetchall()                                       # warm up
            times = []
            for _ in range(7):
                t1 = time.perf_counter()
                con.execute(sql).fetchall()
                times.append(time.perf_counter() - t1)
            results.append({
                "layout": label,
                "partitions": len({f.parent for f in files}),
                "files": len(files),
                "avg_file_KB": round(sum(f.stat().st_size for f in files) / len(files) / 1024, 1),
                "total_MB": round(sum(f.stat().st_size for f in files) / 1e6, 2),
                "files_read_for_one_month": len(opened),
                "MB_read_for_one_month": round(sum(f.stat().st_size for f in opened) / 1e6, 2),
                "query_ms": round(sorted(times)[len(times) // 2] * 1000, 1),
                "write_seconds": round(write_s, 1),
            })
            log(f"experiment  {label:28} {len(files):>5} files, reads {len(opened):>4}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    EXPERIMENT_FILE.write_text(json.dumps(results, indent=2))
    return results
