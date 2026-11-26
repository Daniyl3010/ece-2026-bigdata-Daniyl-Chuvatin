"""Lab 08 - Explore Iceberg tables with Spark, executed as a script (each section = a cell of the lab)."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

os.environ["LAB_BUCKET_NAME"] = os.environ["KUBERNETES_NAMESPACE"]
BUCKET = os.environ["LAB_BUCKET_NAME"]
ICEBERG_PACKAGE = os.environ["ICEBERG_PACKAGE"]


def section(title):
    print(f"\n===== {title} =====", flush=True)


def show(q, n=20):
    spark.sql(q).show(n, truncate=False)


spark = (
    SparkSession.builder.appName("lab-iceberg").master("local[2]").config("spark.sql.shuffle.partitions", "8")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.jars.packages", ICEBERG_PACKAGE)
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{BUCKET}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
show("SHOW NAMESPACES IN lab")

section("Create / query the Iceberg table")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
if not spark.catalog.tableExists("lab.silver.orders"):
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet").writeTo("lab.silver.orders").createOrReplace()
show("SELECT count(*) AS orders, sum(quantity) AS quantity FROM lab.silver.orders")

section("Explore Iceberg metadata")
show("SELECT * FROM lab.silver.orders.snapshots")
show("SELECT file_path, file_format, record_count, file_size_in_bytes FROM lab.silver.orders.files")

section("Create a second snapshot")
stg_orders = spark.table("lab.silver.orders")
stg_orders.show(5)
new_orders = stg_orders.limit(3).withColumn("order_id", F.expr("uuid()"))
new_orders.writeTo("lab.silver.orders").append()
show("SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots ORDER BY committed_at")
show("SELECT count(*) FROM lab.silver.orders")
show("SELECT file_path, record_count FROM lab.silver.orders.files")

section("Time travel")
snapshots = spark.sql("SELECT snapshot_id FROM lab.silver.orders.snapshots ORDER BY committed_at").collect()
print(snapshots)
first_snapshot = snapshots[0]["snapshot_id"]
show(f"SELECT count(*) FROM lab.silver.orders VERSION AS OF {first_snapshot}")
show("SELECT count(*) FROM lab.silver.orders")

section("Schema evolution")
spark.sql("ALTER TABLE lab.silver.orders ADD COLUMN source STRING")
show("DESCRIBE lab.silver.orders")
spark.sql("INSERT INTO lab.silver.orders SELECT order_id, user_id, ordered_at, quantity, product, 'spark' FROM lab.silver.orders LIMIT 1")
show("SELECT source, count(*) FROM lab.silver.orders GROUP BY source")
show("SELECT file_path, record_count FROM lab.silver.orders.files")
show("SELECT snapshot_id, operation, summary['added-data-files'] AS added_files FROM lab.silver.orders.snapshots ORDER BY committed_at")

section("Exercise 1: lab.silver.users as an Iceberg table")
if not spark.catalog.tableExists("lab.silver.users"):
    spark.read.parquet(f"s3a://{BUCKET}/silver/spark/users.parquet").writeTo("lab.silver.users").createOrReplace()
show("SELECT count(*) AS users FROM lab.silver.users")

section("Exercise 2: append a batch of users")
users_before = spark.sql("SELECT snapshot_id FROM lab.silver.users.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
batch = (spark.table("lab.silver.users").limit(2)
         .withColumn("user_id", F.expr("uuid()"))
         .withColumn("username", F.concat(F.lit("new_"), F.col("username")))
         .withColumn("email", F.concat(F.lit("new_"), F.col("email"))))
batch.writeTo("lab.silver.users").append()
show("SELECT snapshot_id, operation, committed_at FROM lab.silver.users.snapshots ORDER BY committed_at")

section("Exercise 3: time travel on users")
show(f"SELECT count(*) AS users_before FROM lab.silver.users VERSION AS OF {users_before}")
show("SELECT count(*) AS users_now FROM lab.silver.users")

section("Exercise 4: country column (schema evolution)")
spark.sql("ALTER TABLE lab.silver.users ADD COLUMN country STRING")
spark.sql("""INSERT INTO lab.silver.users
    SELECT uuid(), 'new_user', 'New User', 'F', 'new.user@example.com', DATE '1990-01-01',
           '1 Main Street', 'Springfield', 'IL', '62701', 'US'""")
show("SELECT username, state, country FROM lab.silver.users WHERE country IS NOT NULL")
show("SELECT count(*) AS rows, count(country) AS with_country FROM lab.silver.users")

section("Restore the silver tables for the next modules")
# The lab cleanup deletes the warehouse, but the Polaris and Trino labs register lab.silver.orders/users.
# Instead, the tables are rewritten from the Parquet silver layer: same content as at the end of lab 07.
spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet").writeTo("lab.silver.orders").createOrReplace()
spark.read.parquet(f"s3a://{BUCKET}/silver/spark/users.parquet").writeTo("lab.silver.users").createOrReplace()
show("SELECT (SELECT count(*) FROM lab.silver.orders) AS orders, (SELECT count(*) FROM lab.silver.users) AS users")
spark.stop()
