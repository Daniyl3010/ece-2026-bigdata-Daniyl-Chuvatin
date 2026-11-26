"""Lab 07 - Bronze to silver with Spark DataFrames, executed as a script (each section = a cell)."""
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

os.environ["LAB_BUCKET_NAME"] = os.environ["KUBERNETES_NAMESPACE"]
BUCKET = os.environ["LAB_BUCKET_NAME"]
ICEBERG_PACKAGE = os.environ["ICEBERG_PACKAGE"]


def section(title):
    print(f"\n===== {title} =====", flush=True)


spark = (
    SparkSession.builder.appName("lab-silver-pyspark").master("local[2]").config("spark.sql.shuffle.partitions", "8")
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
print(spark, "Spark", spark.version, "Iceberg", ICEBERG_PACKAGE)
T0 = time.perf_counter()

section("Bronze layer")
users_bronze = spark.read.csv(f"s3a://{BUCKET}/bronze/users.csv", header=True, inferSchema=True, samplingRatio=0.01, multiLine=True)
orders_bronze = spark.read.csv(f"s3a://{BUCKET}/bronze/orders.csv", header=True, inferSchema=True, samplingRatio=0.01, multiLine=True)
# Exercise 3: cache the bronze DataFrames, they are reused by every later step
users_bronze.cache()
orders_bronze.cache()
users_bronze.printSchema()
users_bronze.show(3, truncate=False)
users_bronze.select("address").show(3, truncate=False)

section("Silver users, DataFrame API")
users_typed = (
    users_bronze.select(
        F.col("uuid").cast("string").alias("user_id"),
        F.trim("username").alias("username"),
        F.trim("name").alias("name"),
        F.upper(F.trim("sex")).alias("sex"),
        F.lower(F.trim("mail")).alias("email"),
        F.col("birthdate").cast("date").alias("birthdate"),
        F.split(F.col("address"), "\n").alias("address_lines"),
    )
    .withColumn("street", F.element_at("address_lines", 1))
    .withColumn("address_line_2", F.element_at("address_lines", 2))
    .drop("address_lines")
)
stg_users = users_typed.select(
    "user_id", "username", "name", "sex", "email", "birthdate", "street",
    F.regexp_extract("address_line_2", "^(.+), [A-Z]{2} [0-9]{5}$", 1).alias("city"),
    F.regexp_extract("address_line_2", "([A-Z]{2}) ([0-9]{5})$", 1).alias("state"),
    F.regexp_extract("address_line_2", "([A-Z]{2}) ([0-9]{5})$", 2).alias("zip_code"),
)
stg_users = stg_users.withColumn("city", F.when(F.col("city") == "", None).otherwise(F.col("city")))
stg_users.show(5, truncate=False)

section("Silver orders, window deduplication")
orders_typed = orders_bronze.select(
    F.col("uuid").cast("string").alias("order_id"),
    F.col("user_uuid").cast("string").alias("user_id"),
    F.col("date").cast("timestamp").alias("ordered_at"),
    F.col("quantity").cast("int").alias("quantity"),
    F.lower(F.trim("product")).alias("product"),
)
print("Original:", orders_typed.count())
duplicates = orders_typed.limit(3)
orders_with_duplicates = orders_typed.unionByName(duplicates)
print("With duplicates:", orders_with_duplicates.count())
orders_with_duplicates.groupBy("order_id").count().filter(F.col("count") > 1).show()
dedup_window = Window.partitionBy("order_id").orderBy(F.col("ordered_at").desc())
stg_orders = (orders_with_duplicates.withColumn("row_number", F.row_number().over(dedup_window))
              .filter(F.col("row_number") == 1).drop("row_number"))
print("After deduplication:", stg_orders.count())
stg_orders.groupBy("order_id").count().filter(F.col("count") > 1).show()

section("Same transformation with Spark SQL")
orders_typed.createOrReplaceTempView("orders_typed")
stg_orders_sql = spark.sql("""
    SELECT order_id, user_id, ordered_at, quantity, product
    FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY ordered_at DESC) AS rn FROM orders_typed)
    WHERE rn = 1
""")
stg_orders_sql.show(5)
assert stg_orders.count() == stg_orders_sql.count()
assert set(stg_orders.columns) == set(stg_orders_sql.columns)
print("asserts OK")
stg_users.createOrReplaceTempView("stg_users")
spark.sql("""
    SELECT state, count(*) AS users, sum(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS missing_city
    FROM stg_users GROUP BY state ORDER BY users DESC
""").show(10)
print("Physical plan of the DataFrame dedup:")
stg_orders.explain()

section("Write the silver layer as Parquet")
stg_users.write.mode("overwrite").parquet(f"s3a://{BUCKET}/silver/spark/users.parquet")
stg_orders.write.mode("overwrite").parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet")
users_silver = spark.read.parquet(f"s3a://{BUCKET}/silver/spark/users.parquet")
orders_silver = spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet")
assert users_silver.count() == users_bronze.count()
assert orders_silver.count() == stg_orders.count()
print("Parquet asserts OK - users:", users_silver.count(), "orders:", orders_silver.count(),
      "- output partitions:", stg_orders.rdd.getNumPartitions())

section("Write the silver layer as Iceberg tables")
spark.sql("CREATE NAMESPACE IF NOT EXISTS lab.silver")
stg_users.writeTo("lab.silver.users").createOrReplace()
stg_orders.writeTo("lab.silver.orders").createOrReplace()
spark.sql("SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots").show(truncate=False)
spark.sql("SELECT file_path, file_format, record_count, file_size_in_bytes FROM lab.silver.orders.files").show(truncate=False)
users_iceberg = spark.table("lab.silver.users")
orders_iceberg = spark.table("lab.silver.orders")
assert users_iceberg.count() == users_bronze.count()
assert orders_iceberg.count() == stg_orders.count()
print("Iceberg asserts OK")
print(f"Silver layer built in {time.perf_counter() - T0:.1f} s (session already started)")

section("Exercise 1: birthdate_is_valid, DataFrame API and Spark SQL")
first_orders = stg_orders.groupBy("user_id").agg(F.min("ordered_at").alias("first_ordered_at"))
users_valid_df = (stg_users.join(first_orders, "user_id", "left")
                  .withColumn("birthdate_is_valid",
                              F.col("first_ordered_at").isNull() | (F.col("birthdate").cast("timestamp") <= F.col("first_ordered_at")))
                  .drop("first_ordered_at"))
stg_orders.createOrReplaceTempView("stg_orders")
users_valid_sql = spark.sql("""
    SELECT u.*, (f.first_ordered_at IS NULL OR CAST(u.birthdate AS TIMESTAMP) <= f.first_ordered_at) AS birthdate_is_valid
    FROM stg_users u
    LEFT JOIN (SELECT user_id, min(ordered_at) AS first_ordered_at FROM stg_orders GROUP BY user_id) f USING (user_id)
""")
users_valid_df.groupBy("birthdate_is_valid").count().orderBy("birthdate_is_valid").show()
diff = users_valid_df.select("user_id", "birthdate_is_valid").exceptAll(users_valid_sql.select("user_id", "birthdate_is_valid")).count()
print("rows differing between DataFrame and SQL versions:", diff)

section("Exercise 2: regexp_extract vs Python UDF vs pandas_udf")
import pandas as pd  # noqa: E402
from pyspark.sql.functions import pandas_udf, udf  # noqa: E402
import re  # noqa: E402

ZIP = re.compile(r"([A-Z]{2}) ([0-9]{5})$")


@udf("string")
def zip_udf(address):
    m = ZIP.search((address or "").split("\n")[-1])
    return m.group(2) if m else ""


@pandas_udf("string")
def zip_pandas(address: pd.Series) -> pd.Series:
    return address.fillna("").str.split("\n").str[-1].str.extract(r"([A-Z]{2}) ([0-9]{5})$")[1].fillna("")


def bench(label, col, n=5):
    df = users_bronze.select(col.alias("zip"))
    df.count()  # warm-up
    t = time.perf_counter()
    for _ in range(n):
        df.agg(F.count("zip")).collect()
    print(f"{label:<16} {1000 * (time.perf_counter() - t) / n:7.1f} ms per run")


bench("regexp_extract", F.regexp_extract(F.element_at(F.split("address", "\n"), 2), "([A-Z]{2}) ([0-9]{5})$", 2))
bench("python udf", zip_udf("address"))
bench("pandas_udf", zip_pandas("address"))
check = users_bronze.select(
    F.regexp_extract(F.element_at(F.split("address", "\n"), 2), "([A-Z]{2}) ([0-9]{5})$", 2).alias("a"),
    zip_udf("address").alias("b"), zip_pandas("address").alias("c")).filter("a != b OR a != c").count()
print("rows where the 3 versions disagree:", check)

section("Exercise 4: append + time travel")
snap_before = spark.sql("SELECT snapshot_id FROM lab.silver.orders.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
new_order = spark.createDataFrame(
    [("00000000-0000-0000-0000-00000000a001", stg_orders.first()["user_id"], None, 2, "cookie")],
    "order_id string, user_id string, ordered_at timestamp, quantity int, product string",
).withColumn("ordered_at", F.current_timestamp())
new_order.writeTo("lab.silver.orders").append()
spark.sql("SELECT snapshot_id, operation, committed_at FROM lab.silver.orders.snapshots ORDER BY committed_at").show(truncate=False)
print("current rows:", spark.table("lab.silver.orders").count())
print("VERSION AS OF", snap_before, "->", spark.sql(f"SELECT count(*) FROM lab.silver.orders VERSION AS OF {snap_before}").first()[0])
new_order.write.mode("append").parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet")
print("Parquet directory after append:", spark.read.parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet").count(),
      "rows - no history, the previous state is lost")
# Restore the lab state: remove the appended row from both outputs
spark.sql(f"CALL lab.system.rollback_to_snapshot('silver.orders', {snap_before})")
stg_orders.write.mode("overwrite").parquet(f"s3a://{BUCKET}/silver/spark/orders.parquet")
print("after rollback:", spark.table("lab.silver.orders").count(), "rows")

spark.stop()
