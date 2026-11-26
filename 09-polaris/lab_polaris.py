"""Lab 09 / lab-2 - Govern Iceberg tables with Polaris. Usage: spark-submit lab_polaris.py <step>
steps: dev (register, create, schema change, ex. 1), analyst (reads + forbidden writes), dev-check, reader (ex. 2),
trino-ex5 (module 10, lab 3, exercise 5: the orders_by_state_month aggregation computed by Spark through Polaris)."""
import os
import sys

from pyspark.sql import SparkSession

STEP = sys.argv[1]
POLARIS_PRINCIPAL = {"dev": "dev", "dev-check": "dev", "analyst": "analyst", "reader": "reader", "trino-ex5": "dev"}[STEP]
POLARIS_CREDENTIAL = os.environ[f"POLARIS_{POLARIS_PRINCIPAL.upper()}_CREDENTIAL"]
BUCKET = os.environ["LAB_BUCKET_NAME"]
POLARIS_URI = os.environ["POLARIS_URI"]
POLARIS_CATALOG = os.environ["POLARIS_CATALOG"]
ICEBERG_PACKAGE = os.environ["ICEBERG_PACKAGE"]

spark = (
    SparkSession.builder.appName("lab-polaris").master("local[2]").config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION"))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.polaris.type", "rest")
    .config("spark.sql.catalog.polaris.uri", f"{POLARIS_URI}/api/catalog")
    .config("spark.sql.catalog.polaris.warehouse", POLARIS_CATALOG)
    .config("spark.sql.catalog.polaris.credential", POLARIS_CREDENTIAL)
    .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
    .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
    .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
print("Polaris principal:", POLARIS_PRINCIPAL)
print("fs.s3.impl:", spark.sparkContext.getConf().get("spark.hadoop.fs.s3.impl", None))


def section(t):
    print(f"\n===== {t} =====", flush=True)


def show(q, n=20):
    print(f"> {' '.join(q.split())[:150]}")
    spark.sql(q).show(n, truncate=False)


def try_sql(q):
    print(f"> {' '.join(q.split())[:150]}")
    try:
        spark.sql(q).collect()
        print("OK (no error)")
    except Exception as e:  # expected for the forbidden operations
        msg = str(e).splitlines()[0][:300]
        print(f"FAILED as expected: {type(e).__name__}: {msg}")


if STEP == "dev":
    section("Catalogs")
    show("SHOW NAMESPACES IN lab")
    show("SHOW NAMESPACES IN polaris")
    section("Register the silver table in Polaris")
    version = spark.read.text(f"s3a://{BUCKET}/warehouse/silver/orders/metadata/version-hint.text").first()[0].strip()
    print("version-hint.text:", version)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.silver")
    if not spark.catalog.tableExists("polaris.silver.orders"):
        show(f"""CALL polaris.system.register_table(table => 'silver.orders',
                 metadata_file => 's3a://{BUCKET}/warehouse/silver/orders/metadata/v{version}.metadata.json')""")
    show("SELECT count(*) AS orders FROM polaris.silver.orders")
    section("Create tables as dev")
    show("SHOW TABLES IN polaris.silver")
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots")
    spark.table("lab.silver.users").writeTo("polaris.silver.users").createOrReplace()
    show("SELECT count(*) AS users FROM polaris.silver.users")
    section("Schema change as dev")
    spark.sql("ALTER TABLE polaris.silver.users ADD COLUMN country STRING")
    show("DESCRIBE polaris.silver.users")
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.users.snapshots ORDER BY committed_at")
    show("SELECT made_current_at, snapshot_id FROM polaris.silver.users.history")
    show("SELECT timestamp, file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp")

elif STEP == "analyst":
    section("Read as the analyst")
    show("SHOW TABLES IN polaris.silver")
    show("SELECT product, count(*) FROM polaris.silver.orders GROUP BY product ORDER BY product")
    try_sql("INSERT INTO polaris.silver.orders SELECT * FROM polaris.silver.orders LIMIT 1")
    try_sql("ALTER TABLE polaris.silver.users ADD COLUMN phone STRING")

elif STEP == "dev-check":
    section("Snapshots of silver.orders after the failed INSERT (as dev)")
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.orders.snapshots ORDER BY committed_at")
    section("Exercise 1: drop the country column")
    spark.sql("ALTER TABLE polaris.silver.users DROP COLUMN country")
    show("DESCRIBE polaris.silver.users")
    show("SELECT snapshot_id, operation, committed_at FROM polaris.silver.users.snapshots ORDER BY committed_at")
    show("SELECT timestamp, file FROM polaris.silver.users.metadata_log_entries ORDER BY timestamp")
    section("Exercise 2 (setup as dev): gold namespace with a table")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS polaris.gold")
    spark.sql("CREATE TABLE IF NOT EXISTS polaris.gold.product_counts AS SELECT product, count(*) AS orders FROM polaris.silver.orders GROUP BY product")
    show("SHOW TABLES IN polaris.gold")

elif STEP == "reader":
    section("Exercise 2: principal with the silver_reader catalog role")
    show("SHOW TABLES IN polaris.silver")
    show("SELECT count(*) AS orders FROM polaris.silver.orders")
    try_sql("SELECT count(*) FROM polaris.gold.product_counts")
    try_sql("SHOW TABLES IN polaris.gold")

elif STEP == "trino-ex5":
    section("Module 10 - exercise 5: orders_by_state_month computed by Spark through Polaris")
    show("SHOW TABLES IN polaris.gold")
    spark_agg = spark.sql("""
        SELECT u.state, date_trunc('month', o.ordered_at) AS month, count(*) AS orders,
               sum(o.quantity) AS units, count(DISTINCT o.user_id) AS buyers
        FROM polaris.silver.orders AS o JOIN polaris.silver.users AS u ON u.user_id = o.user_id
        GROUP BY u.state, date_trunc('month', o.ordered_at)""")
    spark_agg.createOrReplaceTempView("spark_agg")
    show("SELECT count(*) AS spark_rows, sum(orders) AS spark_orders, sum(units) AS spark_units FROM spark_agg")
    show("SELECT count(*) AS trino_rows, sum(orders) AS trino_orders, sum(units) AS trino_units FROM polaris.gold.orders_by_state_month")
    show("""SELECT count(*) AS rows_differing FROM (
              (SELECT state, orders, units, buyers FROM spark_agg
               EXCEPT SELECT state, orders, units, buyers FROM polaris.gold.orders_by_state_month)
              UNION ALL
              (SELECT state, orders, units, buyers FROM polaris.gold.orders_by_state_month
               EXCEPT SELECT state, orders, units, buyers FROM spark_agg))""")

spark.stop()
