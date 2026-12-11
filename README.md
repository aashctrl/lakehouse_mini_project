# Raw-to-Curated Lakehouse Mini-Project

PySpark cleans and joins the Olist Brazilian e-commerce data into a bronze / silver / gold lakehouse
(partitioned Parquet, star schema). DuckDB reads the Parquet files to build a data catalog and to power a
Streamlit app. Author: Aashi Agarwal, ERP ID 0241BTCS001.

Dataset: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## 1. Get the data
Download the Olist zip from Kaggle (login needed) and unzip these 8 files into `data/raw/`:
olist_customers_dataset.csv, olist_orders_dataset.csv, olist_order_items_dataset.csv,
olist_order_payments_dataset.csv, olist_order_reviews_dataset.csv, olist_products_dataset.csv,
olist_sellers_dataset.csv, product_category_name_translation.csv
(The geolocation file is not used.)


## 2. Run the pipeline
    pip install -r requirements-pipeline.txt
    python -m pipeline.run_pipeline --experiment
Needs Java 17 or 21. It writes data/bronze, data/silver, data/gold and catalog/*.json, then checks that the
catalog matches the files and fails if it does not.

Windows: PySpark needs Hadoop's winutils. Either run in WSL or Google Colab, or download winutils.exe and
hadoop.dll for the Hadoop version into C:\hadoop\bin and set HADOOP_HOME=C:\hadoop.

## 3. Run the app
    pip install -r requirements.txt
    streamlit run app.py

## 4. Push to GitHub and deploy
Commit data/bronze, data/silver, data/gold and catalog/ (Parquet is marked binary in .gitattributes).
Do not commit data/raw. Check the repo is under GitHub's limits (100 MB per file). Then on
share.streamlit.io create an app from the repo with main file `app.py`. It uses requirements.txt
(no Spark needed). If the full data is too big for the repo, drop the bronze layer from the commit and
the catalog page will list it as MISSING, which is the intended sync behaviour, or rerun the pipeline
and commit again.

## 5. Report
1. Put the two links in report/report_config.json.
2. `pip install -r requirements-report.txt` and `playwright install chromium` (or pass --chrome).
3. `python tools/capture_screenshots.py --url https://YOUR-APP.streamlit.app`
4. `python tools/build_report.py` -> report/Lakehouse_Project_Report.docx
Open it in Word and update the table of contents (F9).

## Design notes
- fact_order_items partitioned by order_year, order_month; fact_payments by order_year; dimensions unpartitioned.
- Catalog is generated from the files with DuckDB. Fingerprint = file count + bytes + rows (not mtimes, since git resets them).
  Statuses: IN_SYNC, STALE, MISSING, UNCATALOGUED.
- SQL explorer: single SELECT/WITH only, 1000-row cap, external file access disabled.
