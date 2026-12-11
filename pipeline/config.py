"""Shared paths and table definitions for the lakehouse project."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent   # project folder (one level above this package)
RAW = ROOT / "data" / "raw"
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"
CATALOG_DIR = ROOT / "catalog"
CATALOG_FILE = CATALOG_DIR / "catalog.json"
DQ_FILE = CATALOG_DIR / "dq_report.json"

# Raw Olist files and the columns we expect in each (checked before ingestion)
RAW_FILES = {
    "customers": ("olist_customers_dataset.csv",
                  ["customer_id", "customer_unique_id", "customer_zip_code_prefix",
                   "customer_city", "customer_state"]),
    "orders": ("olist_orders_dataset.csv",
               ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
                "order_approved_at", "order_delivered_carrier_date",
                "order_delivered_customer_date", "order_estimated_delivery_date"]),
    "order_items": ("olist_order_items_dataset.csv",
                    ["order_id", "order_item_id", "product_id", "seller_id",
                     "shipping_limit_date", "price", "freight_value"]),
    "payments": ("olist_order_payments_dataset.csv",
                 ["order_id", "payment_sequential", "payment_type",
                  "payment_installments", "payment_value"]),
    "reviews": ("olist_order_reviews_dataset.csv",
                ["review_id", "order_id", "review_score", "review_comment_title",
                 "review_comment_message", "review_creation_date",
                 "review_answer_timestamp"]),
    "products": ("olist_products_dataset.csv",
                 ["product_id", "product_category_name", "product_name_lenght",
                  "product_description_lenght", "product_photos_qty", "product_weight_g",
                  "product_length_cm", "product_height_cm", "product_width_cm"]),
    "sellers": ("olist_sellers_dataset.csv",
                ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"]),
    "category_translation": ("product_category_name_translation.csv",
                             ["product_category_name", "product_category_name_english"]),
}

# Every table the catalog tracks: name -> (layer, folder)
TABLES = {
    **{f"bronze_{n}": ("bronze", BRONZE / n) for n in RAW_FILES},
    **{f"silver_{n}": ("silver", SILVER / n) for n in
       ["customers", "orders", "order_items", "payments", "reviews", "products", "sellers"]},
    **{n: ("gold", GOLD / n) for n in
       ["dim_date", "dim_customer", "dim_product", "dim_seller",
        "fact_order_items", "fact_payments"]},
}
