"""GOLD layer: star schema (dimensions + facts) written as partitioned Parquet."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from .common import log, write_parquet
from .config import GOLD, SILVER


def build_gold(spark):
    s = {t: spark.read.parquet((SILVER / t).as_posix()) for t in
         ["customers", "sellers", "products", "orders", "order_items", "payments", "reviews"]}

    # --- dimensions (surrogate key = row_number over the natural key) -----------
    def with_key(df, key_name, order_col):
        w = Window.orderBy(order_col)
        return df.withColumn(key_name, F.row_number().over(w).cast("int"))

    dim_customer = with_key(s["customers"], "customer_key", "customer_id").select(
        "customer_key", "customer_id", "customer_unique_id", "customer_city", "customer_state",
        "customer_zip_code_prefix")
    dim_seller = with_key(s["sellers"], "seller_key", "seller_id").select(
        "seller_key", "seller_id", "seller_city", "seller_state", "seller_zip_code_prefix")
    dim_product = with_key(s["products"], "product_key", "product_id").select(
        "product_key", "product_id", "category_en", "product_category_name", "product_photos_qty",
        "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm")

    lo, hi = s["orders"].agg(F.min(F.to_date("order_purchase_timestamp")),
                             F.max(F.to_date("order_purchase_timestamp"))).first()
    dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{lo}'), to_date('{hi}'), interval 1 day)) AS full_date")
                .select(F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"), "full_date",
                        F.year("full_date").alias("year"), F.quarter("full_date").alias("quarter"),
                        F.month("full_date").alias("month"),
                        F.date_format("full_date", "MMMM").alias("month_name"),
                        F.dayofmonth("full_date").alias("day"),
                        F.date_format("full_date", "EEEE").alias("weekday_name"),
                        F.dayofweek("full_date").isin(1, 7).alias("is_weekend")))

    # --- fact_order_items: grain = one item line of an order --------------------
    review_agg = s["reviews"].groupBy("order_id").agg(F.round(F.avg("review_score"), 2).alias("review_score"))
    fact_items = (s["order_items"]
                  .join(s["orders"], "order_id")
                  .join(review_agg, "order_id", "left")
                  .join(dim_customer.select("customer_id", "customer_key"), "customer_id")
                  .join(dim_product.select("product_id", "product_key"), "product_id")
                  .join(dim_seller.select("seller_id", "seller_key"), "seller_id")
                  .select("order_id", "order_item_id", "customer_key", "product_key", "seller_key",
                          F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
                          F.col("order_purchase_timestamp").alias("purchase_ts"), "order_status",
                          "price", "freight_value", (F.col("price") + F.col("freight_value")).alias("item_total"),
                          "delivery_days", "delivery_delay_days", "is_late", "review_score",
                          F.year("order_purchase_timestamp").alias("order_year"),
                          F.month("order_purchase_timestamp").alias("order_month")))

    # --- fact_payments: grain = one payment of an order -------------------------
    fact_pay = (s["payments"].join(s["orders"].select("order_id", "customer_id", "order_purchase_timestamp"), "order_id")
                .join(dim_customer.select("customer_id", "customer_key"), "customer_id")
                .select("order_id", "payment_sequential", "customer_key",
                        F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("purchase_date_key"),
                        "payment_type", "payment_installments", "payment_value",
                        F.year("order_purchase_timestamp").alias("order_year")))

    # Partition choices (see report): the big fact is split by year+month (a natural
    # query filter, ~20-25 partitions of a useful size). The smaller payments fact is
    # split by year only, because year+month would create tiny files. Dimensions are small
    # and unpartitioned: a single file is faster to read than many.
    write_parquet(dim_date, GOLD / "dim_date")
    write_parquet(dim_customer, GOLD / "dim_customer")
    write_parquet(dim_product, GOLD / "dim_product")
    write_parquet(dim_seller, GOLD / "dim_seller")
    write_parquet(fact_items, GOLD / "fact_order_items", ["order_year", "order_month"])
    write_parquet(fact_pay, GOLD / "fact_payments", ["order_year"])
    for name, df in [("dim_date", dim_date), ("dim_customer", dim_customer), ("dim_product", dim_product),
                     ("dim_seller", dim_seller), ("fact_order_items", fact_items), ("fact_payments", fact_pay)]:
        log(f"gold    {name:22} {df.count():>8} rows")
