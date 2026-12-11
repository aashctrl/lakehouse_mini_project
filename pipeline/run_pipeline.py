"""Entry point: raw CSV -> bronze -> silver -> gold -> quality checks -> catalog.

    python -m pipeline.run_pipeline                 # normal run
    python -m pipeline.run_pipeline --experiment    # also run the partitioning experiment
"""
import argparse
import json
import time
import uuid

from . import bronze, catalog, common, gold, partition_experiment, quality, silver
from .common import get_spark, log
from .config import CATALOG_DIR, DQ_FILE, RAW

RUN_LOG = CATALOG_DIR / "run_log.json"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--experiment", action="store_true", help="also compare partition layouts")
    args = ap.parse_args()

    t_start = time.time()
    run_id = uuid.uuid4().hex[:8]
    steps = {}
    spark = get_spark()
    log(f"run {run_id} started")

    for name, fn in [("bronze", bronze.build_bronze), ("silver", silver.build_silver), ("gold", gold.build_gold)]:
        t = time.time()
        fn(spark)
        steps[name] = round(time.time() - t, 1)
    if args.experiment:
        t = time.time()
        partition_experiment.run(spark)
        steps["partition_experiment"] = round(time.time() - t, 1)
    spark_version = spark.version
    spark.stop()

    t = time.time()
    results = quality.run_and_save()
    steps["quality_checks"] = round(time.time() - t, 1)
    failed = [r for r in results if r["status"] != "PASS"]
    log(f"quality checks: {len(results) - len(failed)}/{len(results)} passed")
    if failed:
        raise RuntimeError("quality checks failed: " + "; ".join(f"{r['table']}: {r['check']}" for r in failed))

    CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    DQ_FILE.write_text(json.dumps({"run_id": run_id, "rules": common.DQ}, indent=2))
    run_meta = {"run_id": run_id, "duration_seconds": round(time.time() - t_start, 1),
                "spark_version": spark_version, "synthetic_data": (RAW / "_SYNTHETIC_DATA.txt").exists()}
    t = time.time()
    cat = catalog.build_catalog(run_meta)
    steps["catalog"] = round(time.time() - t, 1)
    log(f"catalog written: {len(cat['tables'])} tables")
    for table, (status, detail) in catalog.verify_catalog(cat).items():
        if status != "IN_SYNC":
            raise RuntimeError(f"catalog out of sync right after the run: {table} {status} {detail}")

    rc = {t["table"]: t["row_count"] for t in cat["tables"]}
    flow = [{"entity": e, "raw_csv_rows": rc[f"bronze_{e}"], "silver_rows": rc[f"silver_{e}"],
             "rows_removed": rc[f"bronze_{e}"] - rc[f"silver_{e}"]}
            for e in ["customers", "orders", "order_items", "payments", "reviews", "products", "sellers"]]
    RUN_LOG.write_text(json.dumps({"run_id": run_id, "step_seconds": steps, "row_flow": flow}, indent=2))
    log(f"catalog verified IN_SYNC. Done in {time.time() - t_start:.0f}s")


if __name__ == "__main__":
    main()
