"""SILVER layer: type casting, cleaning, validation, de-duplication and enrichment."""
from pyspark.sql import functions as F

from .common import DQ, log, rule_dedupe, rule_fix, rule_reject, rule_semi, write_parquet
from .config import BRONZE, RAW_FILES, SILVER


def build_silver(spark):
    b = {t: spark.read.parquet((BRONZE / t).as_posix()) for t in RAW_FILES}
    ts = lambda c: F.to_timestamp(F.col(c))                    # noqa: E731

    # --- customers -------------------------------------------------------------
    cust = (b["customers"]
            .withColumn("customer_id", F.trim("customer_id"))
            .withColumn("customer_unique_id", F.trim("customer_unique_id"))
            .withColumn("customer_zip_code_prefix", F.lpad(F.trim("customer_zip_code_prefix"), 5, "0"))
            .withColumn("customer_city", F.initcap(F.trim("customer_city")))
            .withColumn("customer_state", F.upper(F.trim("customer_state")))
            .select("customer_id", "customer_unique_id", "customer_zip_code_prefix",
                    "customer_city", "customer_state"))
    cust = rule_reject(cust, "customers", "customer_id is not null", F.col("customer_id").isNotNull())
    cust = rule_dedupe(cust, "customers", "one row per customer_id", ["customer_id"])

    # --- sellers ---------------------------------------------------------------
    sell = (b["sellers"]
            .withColumn("seller_id", F.trim("seller_id"))
            .withColumn("seller_zip_code_prefix", F.lpad(F.trim("seller_zip_code_prefix"), 5, "0"))
            .withColumn("seller_city", F.initcap(F.trim("seller_city")))
            .withColumn("seller_state", F.upper(F.trim("seller_state")))
            .select("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"))
    sell = rule_dedupe(sell, "sellers", "one row per seller_id", ["seller_id"])

    # --- products (+ English category names) -----------------------------------
    trans = (b["category_translation"].select(
        F.trim("product_category_name").alias("product_category_name"),
        F.trim("product_category_name_english").alias("category_en")))
    prod = (b["products"]
            .withColumnRenamed("product_name_lenght", "product_name_length")           # source typo
            .withColumnRenamed("product_description_lenght", "product_description_length")
            .withColumn("product_id", F.trim("product_id"))
            .withColumn("product_category_name",
                        F.nullif(F.trim("product_category_name"), F.lit("")))
            .withColumn("product_weight_g", F.col("product_weight_g").cast("int"))
            .withColumn("product_photos_qty", F.col("product_photos_qty").cast("int"))
            .withColumn("product_name_length", F.col("product_name_length").cast("int"))
            .withColumn("product_description_length", F.col("product_description_length").cast("int"))
            .withColumn("product_length_cm", F.col("product_length_cm").cast("int"))
            .withColumn("product_height_cm", F.col("product_height_cm").cast("int"))
            .withColumn("product_width_cm", F.col("product_width_cm").cast("int")))
    prod = rule_dedupe(prod, "products", "one row per product_id", ["product_id"])
    prod = rule_fix(prod, "products", "weight <= 0 treated as unknown (NULL)",
                    F.col("product_weight_g") <= 0, "product_weight_g", F.lit(None).cast("int"))
    n_nocat = prod.filter(F.col("product_category_name").isNull()).count()
    DQ.append({"table": "products", "rule": "missing category set to 'unknown'", "action": "repaired",
               "rows_affected": n_nocat, "rows_before": prod.count(), "rows_after": prod.count()})
    prod = (prod.join(trans, on="product_category_name", how="left")
            .withColumn("category_en",
                        F.coalesce(F.col("category_en"), F.col("product_category_name"), F.lit("unknown")))
            .withColumn("product_category_name", F.coalesce("product_category_name", F.lit("unknown")))
            .select("product_id", "product_category_name", "category_en", "product_name_length",
                    "product_description_length", "product_photos_qty", "product_weight_g",
                    "product_length_cm", "product_height_cm", "product_width_cm"))

    # --- orders (+ delivery metrics) -------------------------------------------
    orders = (b["orders"]
              .withColumn("order_id", F.trim("order_id"))
              .withColumn("customer_id", F.trim("customer_id"))
              .withColumn("order_status", F.lower(F.trim("order_status")))
              .withColumn("order_purchase_timestamp", ts("order_purchase_timestamp"))
              .withColumn("order_approved_at", ts("order_approved_at"))
              .withColumn("order_delivered_carrier_date", ts("order_delivered_carrier_date"))
              .withColumn("order_delivered_customer_date", ts("order_delivered_customer_date"))
              .withColumn("order_estimated_delivery_date", ts("order_estimated_delivery_date"))
              .select("order_id", "customer_id", "order_status", "order_purchase_timestamp",
                      "order_approved_at", "order_delivered_carrier_date",
                      "order_delivered_customer_date", "order_estimated_delivery_date"))
    orders = rule_reject(orders, "orders", "order_id, customer_id and purchase time are not null",
                         F.col("order_id").isNotNull() & F.col("customer_id").isNotNull()
                         & F.col("order_purchase_timestamp").isNotNull())
    orders = rule_dedupe(orders, "orders", "one row per order_id", ["order_id"])
    orders = rule_reject(orders, "orders", "status is a known value",
                         F.col("order_status").isin("delivered", "shipped", "canceled", "unavailable",
                                                    "invoiced", "processing", "approved", "created"))
    orders = rule_semi(orders, cust, "orders", "customer_id exists in customers", "customer_id")
    orders = rule_fix(orders, "orders", "delivered before purchase -> delivery date set to NULL",
                      F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp"),
                      "order_delivered_customer_date", F.lit(None).cast("timestamp"))
    orders = (orders
              .withColumn("delivery_days", F.datediff("order_delivered_customer_date", "order_purchase_timestamp"))
              .withColumn("delivery_delay_days",
                          F.datediff("order_delivered_customer_date", "order_estimated_delivery_date"))
              .withColumn("is_late", F.when(F.col("order_delivered_customer_date").isNull(), F.lit(None))
                          .otherwise(F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"))))

    # --- order items -----------------------------------------------------------
    items = (b["order_items"]
             .withColumn("order_id", F.trim("order_id"))
             .withColumn("product_id", F.trim("product_id"))
             .withColumn("seller_id", F.trim("seller_id"))
             .withColumn("order_item_id", F.col("order_item_id").cast("int"))
             .withColumn("shipping_limit_date", ts("shipping_limit_date"))
             .withColumn("price", F.col("price").cast("double"))
             .withColumn("freight_value", F.col("freight_value").cast("double"))
             .select("order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date",
                     "price", "freight_value"))
    items = rule_dedupe(items, "order_items", "one row per (order_id, order_item_id)",
                        ["order_id", "order_item_id"])
    items = rule_reject(items, "order_items", "price > 0 and freight_value >= 0",
                        (F.col("price") > 0) & (F.col("freight_value") >= 0))
    items = rule_semi(items, orders, "order_items", "order_id exists in orders", "order_id")
    items = rule_semi(items, prod, "order_items", "product_id exists in products", "product_id")
    items = rule_semi(items, sell, "order_items", "seller_id exists in sellers", "seller_id")

    # --- payments --------------------------------------------------------------
    pay = (b["payments"]
           .withColumn("order_id", F.trim("order_id"))
           .withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
           .withColumn("payment_type", F.lower(F.trim("payment_type")))
           .withColumn("payment_installments", F.col("payment_installments").cast("int"))
           .withColumn("payment_value", F.col("payment_value").cast("double"))
           .select("order_id", "payment_sequential", "payment_type", "payment_installments",
                   "payment_value"))
    pay = rule_dedupe(pay, "payments", "one row per (order_id, payment_sequential)",
                      ["order_id", "payment_sequential"])
    pay = rule_reject(pay, "payments", "payment_value > 0 and type is defined",
                      (F.col("payment_value") > 0) & (F.col("payment_type") != "not_defined"))
    pay = rule_semi(pay, orders, "payments", "order_id exists in orders", "order_id")

    # --- reviews ---------------------------------------------------------------
    rev = (b["reviews"]
           .withColumn("review_id", F.trim("review_id"))
           .withColumn("order_id", F.trim("order_id"))
           .withColumn("review_score", F.col("review_score").cast("int"))
           .withColumn("review_creation_date", ts("review_creation_date"))
           .withColumn("review_answer_timestamp", ts("review_answer_timestamp"))
           .select("review_id", "order_id", "review_score", "review_comment_title",
                   "review_comment_message", "review_creation_date", "review_answer_timestamp"))
    rev = rule_dedupe(rev, "reviews", "one row per (review_id, order_id)", ["review_id", "order_id"],
                      order_col="review_answer_timestamp")
    rev = rule_reject(rev, "reviews", "review_score between 1 and 5",
                      F.col("review_score").between(1, 5))
    rev = rule_semi(rev, orders, "reviews", "order_id exists in orders", "order_id")

    for name, df in [("customers", cust), ("sellers", sell), ("products", prod), ("orders", orders),
                     ("order_items", items), ("payments", pay), ("reviews", rev)]:
        write_parquet(df, SILVER / name)
        log(f"silver  {name:22} {df.count():>8} rows")
