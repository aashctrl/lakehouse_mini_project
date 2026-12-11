"""BRONZE layer: raw CSV -> Parquet, no cleaning, everything kept as text plus audit columns."""
from datetime import datetime, timezone

from pyspark.sql import functions as F

from .common import log, write_parquet
from .config import BRONZE, RAW, RAW_FILES


def build_bronze(spark):
    run_ts = datetime.now(timezone.utc).isoformat(timespec="seconds")
    for table, (filename, expected) in RAW_FILES.items():
        path = RAW / filename
        if not path.exists():
            raise FileNotFoundError(f"{path} not found. Download the Olist dataset from Kaggle "
                                    f"into data/raw/ (see README).")
        df = (spark.read.option("header", True).option("multiLine", True)
              .option("quote", '"').option("escape", '"').csv(path.as_posix()))
        missing = set(expected) - set(df.columns)
        if missing:                                           # fail loudly on schema drift
            raise ValueError(f"{filename}: expected columns missing: {sorted(missing)}")
        df = (df.select(*expected)
              .withColumn("_source_file", F.lit(filename))
              .withColumn("_ingested_at", F.lit(run_ts)))
        write_parquet(df, BRONZE / table)
        log(f"bronze  {table:22} {df.count():>8} rows")
