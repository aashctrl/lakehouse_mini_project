"""Post-build checks on the star schema, run with DuckDB on the finished Parquet files.

Each check returns PASS or FAIL. Results go to catalog/quality_report.json and the run fails
if any check fails, so a broken gold layer is never published.
"""
import json

import duckdb

from .config import CATALOG_DIR, GOLD, SILVER

QUALITY_FILE = CATALOG_DIR / "quality_report.json"


def _scan(layer_dir, table):
    return f"read_parquet('{(layer_dir / table).as_posix()}/**/*.parquet', hive_partitioning=true)"


def run_checks():
    con = duckdb.connect()
    for t in ["dim_date", "dim_customer", "dim_product", "dim_seller", "fact_order_items", "fact_payments"]:
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM {_scan(GOLD, t)}")
    for t in ["order_items", "payments", "customers", "products", "sellers"]:
        con.execute(f"CREATE VIEW s_{t} AS SELECT * FROM {_scan(SILVER, t)}")

    results = []

    def check(name, table, sql, expect_zero=True, expected=None):
        """sql returns one number. PASS when it is 0 (violations) or equals `expected`."""
        value = con.execute(sql).fetchone()[0]
        ok = (value == 0) if expect_zero else (value == expected)
        results.append({"check": name, "table": table, "value": float(value) if value is not None else None,
                        "status": "PASS" if ok else "FAIL"})

    # 1. primary keys are unique
    for table, key in [("dim_date", "date_key"), ("dim_customer", "customer_key"),
                       ("dim_product", "product_key"), ("dim_seller", "seller_key")]:
        check(f"{key} is unique (duplicate keys)", table,
              f"SELECT count(*) - count(DISTINCT {key}) FROM {table}")
    check("(order_id, order_item_id) is unique (duplicate rows)", "fact_order_items",
          "SELECT count(*) - count(DISTINCT (order_id, order_item_id)) FROM fact_order_items")
    check("(order_id, payment_sequential) is unique (duplicate rows)", "fact_payments",
          "SELECT count(*) - count(DISTINCT (order_id, payment_sequential)) FROM fact_payments")

    # 2. foreign keys all find their dimension row (no orphans)
    for fact, col, dim, dim_key in [("fact_order_items", "customer_key", "dim_customer", "customer_key"),
                                    ("fact_order_items", "product_key", "dim_product", "product_key"),
                                    ("fact_order_items", "seller_key", "dim_seller", "seller_key"),
                                    ("fact_order_items", "purchase_date_key", "dim_date", "date_key"),
                                    ("fact_payments", "customer_key", "dim_customer", "customer_key"),
                                    ("fact_payments", "purchase_date_key", "dim_date", "date_key")]:
        check(f"{col} exists in {dim} (orphan rows)", fact,
              f"SELECT count(*) FROM {fact} f LEFT JOIN {dim} d ON f.{col} = d.{dim_key} WHERE d.{dim_key} IS NULL")

    # 3. no row or money lost between silver and gold
    check("row count equals silver order_items", "fact_order_items",
          "SELECT (SELECT count(*) FROM fact_order_items) - (SELECT count(*) FROM s_order_items)")
    check("row count equals silver payments", "fact_payments",
          "SELECT (SELECT count(*) FROM fact_payments) - (SELECT count(*) FROM s_payments)")
    check("sum(price) equals silver (difference)", "fact_order_items",
          "SELECT round((SELECT sum(price) FROM fact_order_items) - (SELECT sum(price) FROM s_order_items), 2)")
    check("sum(payment_value) equals silver (difference)", "fact_payments",
          "SELECT round((SELECT sum(payment_value) FROM fact_payments) - (SELECT sum(payment_value) FROM s_payments), 2)")
    check("row count equals silver customers", "dim_customer",
          "SELECT (SELECT count(*) FROM dim_customer) - (SELECT count(*) FROM s_customers)")

    # 4. value rules
    check("price and freight are not negative (bad rows)", "fact_order_items",
          "SELECT count(*) FROM fact_order_items WHERE price < 0 OR freight_value < 0")
    check("review_score is between 1 and 5 (bad rows)", "fact_order_items",
          "SELECT count(*) FROM fact_order_items WHERE review_score IS NOT NULL AND (review_score < 1 OR review_score > 5)")
    check("purchase year/month match the partition columns (bad rows)", "fact_order_items",
          "SELECT count(*) FROM fact_order_items WHERE purchase_date_key // 10000 <> order_year "
          "OR (purchase_date_key // 100) % 100 <> order_month")
    return results


def run_and_save():
    results = run_checks()
    CATALOG_DIR.mkdir(parents=True, exist_ok=True)
    QUALITY_FILE.write_text(json.dumps(results, indent=2))
    return results
