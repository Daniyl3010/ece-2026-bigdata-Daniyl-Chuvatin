"""Lab 06 - PySpark RDD, executed as a script (each section = a cell of the lab)."""
import json
import re
import time
import urllib.request
from operator import add

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("lab-rdd").master("local[2]").config("spark.sql.shuffle.partitions", "8").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")
UI = sc.uiWebUrl or "http://localhost:4040"
print("Spark", spark.version, "- UI:", UI)


def stages():
    """Read the stages from the Spark UI REST API (same data as the Stages tab)."""
    app = sc.applicationId
    with urllib.request.urlopen(f"http://localhost:4040/api/v1/applications/{app}/stages") as r:
        return json.load(r)


def section(title):
    print(f"\n===== {title} =====")


section("RDD creation and partitions")
users_lines = sc.textFile("users.csv")
orders_lines = sc.textFile("orders.csv")
print("users partitions:", users_lines.getNumPartitions())
print("orders partitions:", orders_lines.getNumPartitions())
print("sc.defaultMinPartitions:", sc.defaultMinPartitions, "- defaultParallelism:", sc.defaultParallelism)
orders_repartitioned = orders_lines.repartition(8)
print("repartition(8):", orders_repartitioned.getNumPartitions())
print("coalesce(1):", orders_repartitioned.coalesce(1).getNumPartitions())

section("Lazy evaluation and lineage")
header = orders_lines.first()
orders_data = orders_lines.filter(lambda line: line != header and line.strip() != "")
print(orders_data.toDebugString().decode())
n_before = len(stages())
print("count:", orders_data.count())
print("count again:", orders_data.count())
print("stages created by the 2 counts:", len(stages()) - n_before, "(no cache: the file is read again each time)")

section("The cost of no schema: the multiline address")
for line in users_lines.take(6):
    print(line)
print("users_lines.count():", users_lines.count())
UUID_AT_START = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
users_records = users_lines.filter(lambda line: UUID_AT_START.match(line) is not None)
print("users_records.count():", users_records.count())

section("Manual parsing of orders")


def parse_order(line):
    order_id, user_id, date, quantity, product = line.split(",")
    return {"order_id": order_id, "user_id": user_id, "date": date,
            "quantity": int(quantity), "product": product.strip().lower()}


orders_rdd = orders_data.map(parse_order).cache()
print(orders_rdd.take(3))
try:
    sc.parallelize(["a,b,2020-01-01,3,cookie,extra"]).map(parse_order).collect()
except Exception as e:  # malformed line: fails at the action, not at read time
    print("Malformed line ->", type(e).__name__, str(e).splitlines()[-1][:120])

section("Key-value RDDs: total quantity per user")
user_quantity = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
print(user_quantity.take(5))
user_quantity_grouped = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).groupByKey().mapValues(sum)
print(user_quantity_grouped.take(5))
print("same result:", dict(user_quantity.collect()) == dict(user_quantity_grouped.collect()))
print("Shuffle per stage (Spark UI REST API):")
for s in sorted(stages(), key=lambda s: s["stageId"]):
    if s.get("shuffleWriteBytes") or s.get("shuffleReadBytes"):
        print(f"  stage {s['stageId']:>3} {s['name'][:45]:<45} shuffleWrite={s['shuffleWriteBytes']:>7} B "
              f"records={s['shuffleWriteRecords']:>5} shuffleRead={s['shuffleReadBytes']:>7} B")

section("Manual deduplication")


def most_recent(order_a, order_b):
    return order_a if order_a["date"] > order_b["date"] else order_b


orders_dedup = orders_rdd.map(lambda o: (o["order_id"], o)).reduceByKey(most_recent).values()
print(orders_rdd.count(), orders_dedup.count())

section("Joining orders with users")


def parse_user_for_join(line):
    fields = line.split(",")
    return fields[0], fields[1]  # uuid, username


users_kv = users_records.map(parse_user_for_join)
orders_kv = orders_rdd.map(lambda o: (o["user_id"], o))
enriched = orders_kv.join(users_kv)
print(enriched.take(3))
print("join count:", enriched.count(), "- leftOuterJoin count:", orders_kv.leftOuterJoin(users_kv).count())

section("Exercise 1: aggregateByKey (order_count, total_quantity)")
agg = orders_rdd.map(lambda o: (o["user_id"], o["quantity"])).aggregateByKey(
    (0, 0), lambda acc, q: (acc[0] + 1, acc[1] + q), lambda a, b: (a[0] + b[0], a[1] + b[1]))
avg = agg.mapValues(lambda v: round(v[1] / v[0], 2))
for uid, (cnt, tot) in sorted(agg.collect())[:5]:
    print(uid, cnt, tot, round(tot / cnt, 2))
print("consistent with reduceByKey:", dict(agg.mapValues(lambda v: v[1]).collect()) == dict(user_quantity.collect()))

section("Exercise 2: orphan order with leftOuterJoin")
fake = orders_rdd.take(1)[0] | {"order_id": "fake-order", "user_id": "00000000-0000-0000-0000-000000000000"}
orders_with_fake = orders_rdd.union(sc.parallelize([fake]))
orphans = orders_with_fake.map(lambda o: (o["user_id"], o)).leftOuterJoin(users_kv).filter(lambda kv: kv[1][1] is None)
print("orders without user:", orphans.count(), orphans.map(lambda kv: kv[1][0]["order_id"]).collect())

section("Exercise 3: DataFrame API equivalent")
orders_df = spark.read.csv("orders.csv", header=True, inferSchema=True).withColumnRenamed("user_uuid", "user_id")
df_quantity = orders_df.groupBy("user_id").sum("quantity")
df_quantity.show(5, truncate=False)
df_quantity.explain()
print(user_quantity.toDebugString().decode())

section("Exercise 4: effect of cache()")


def timed(label, rdd):
    t = time.perf_counter()
    rdd.count()
    return f"{label}: {1000 * (time.perf_counter() - t):.1f} ms"


print(timed("cached orders_rdd.count()", orders_rdd), "|", timed("cached user_quantity.count()", user_quantity))
print("persisted RDD ids (Storage tab):", list(sc._jsc.getPersistentRDDs().keySet().toArray()))
orders_nocache = orders_data.map(parse_order)
uq_nocache = orders_nocache.map(lambda o: (o["user_id"], o["quantity"])).reduceByKey(add)
print(timed("no cache orders.count()", orders_nocache), "|", timed("no cache user_quantity.count()", uq_nocache))

spark.stop()
