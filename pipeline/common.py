"""Shared helpers: Spark session, logging, data-quality rules and the Parquet writer."""
import os
import platform
import sys
from datetime import datetime

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

DQ = []   # one entry per data-quality rule applied in the silver layer


def get_spark():
    if platform.system() == "Windows" and not os.environ.get("HADOOP_HOME"):
        print("WARNING: on Windows PySpark needs HADOOP_HOME (winutils.exe + hadoop.dll). "
              "If writing Parquet fails, see README section 'Windows'.")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    spark = (SparkSession.builder.appName("olist-lakehouse").master("local[*]")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.parquet.compression.codec", "snappy")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


# ----------------------------------------------------------------------------
# data-quality helpers
# ----------------------------------------------------------------------------
def rule_reject(df, table, rule, ok_condition):
    """Keep rows where ok_condition is true; record how many were rejected."""
    before = df.count()
    out = df.filter(ok_condition)
    after = out.count()
    DQ.append({"table": table, "rule": rule, "action": "rejected", "rows_affected": before - after,
               "rows_before": before, "rows_after": after})
    return out


def rule_dedupe(df, table, rule, keys, order_col=None):
    before = df.count()
    if order_col is not None:
        w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
        out = df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    else:
        out = df.dropDuplicates(keys)
    after = out.count()
    DQ.append({"table": table, "rule": rule, "action": "deduplicated", "rows_affected": before - after,
               "rows_before": before, "rows_after": after})
    return out


def rule_semi(df, other, table, rule, key):
    """Referential integrity: keep only rows whose key exists in `other`."""
    before = df.count()
    out = df.join(other.select(key).distinct(), on=key, how="left_semi")
    after = out.count()
    DQ.append({"table": table, "rule": rule, "action": "rejected (orphan)", "rows_affected": before - after,
               "rows_before": before, "rows_after": after})
    return out


def rule_fix(df, table, rule, bad_condition, column, replacement):
    """Repair (not drop) bad values; record how many were repaired."""
    n = df.filter(bad_condition).count()
    DQ.append({"table": table, "rule": rule, "action": "repaired", "rows_affected": n,
               "rows_before": df.count(), "rows_after": df.count()})
    return df.withColumn(column, F.when(bad_condition, replacement).otherwise(F.col(column)))


def write_parquet(df, folder, partition_by=None, repartition=True):
    """Overwrite a table folder. Repartition on the partition columns first so every
    partition directory gets ONE file instead of one tiny file per Spark task."""
    folder.mkdir(parents=True, exist_ok=True)
    if partition_by:
        if repartition:
            df = df.repartition(*partition_by)
        df.write.mode("overwrite").partitionBy(*partition_by).parquet(folder.as_posix())
    else:
        df.coalesce(1).write.mode("overwrite").parquet(folder.as_posix())


