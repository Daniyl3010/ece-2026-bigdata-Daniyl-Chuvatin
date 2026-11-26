"""Lab 10 / lab-2 (silver to gold) and lab-3 (star schema) with Trino, executed as a script.
Each section = a cell of the labs; the same connection is kept for lab-3 as the lab requires."""
import os
import sys

import pandas as pd
import trino

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 20)
pd.set_option("display.max_colwidth", 60)
CATALOG = "lakehouse"
conn = trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                           user=os.environ["TRINO_USER"], http_scheme="http", catalog=CATALOG)


def sql(statement, quiet=False):
    cur = conn.cursor()
    cur.execute(statement)
    rows = cur.fetchall()
    columns = [c[0] for c in cur.description] if cur.description else []
    df = pd.DataFrame(rows, columns=columns)
    if not quiet:
        print(f"> {' '.join(statement.split())[:160]}")
        print(df.to_string(index=False) if len(df) else "(no rows)", "\n", flush=True)
    return df


def try_sql(statement):
    try:
        return sql(statement)
    except Exception as e:
        print(f"> {' '.join(statement.split())[:160]}\nERROR: {type(e).__name__}: {str(e)[:300]}\n")


def section(t):
    print(f"\n===== {t} =====", flush=True)


part = sys.argv[1] if len(sys.argv) > 1 else "all"
if part in ("all", "gold"):
    section("LAB 2 - Connection")
    sql("SELECT version()")
    section("Catalogs, schemas and tables")
    sql("SHOW CATALOGS")
    sql("SHOW SCHEMAS FROM lakehouse")
    sql("SHOW TABLES FROM lakehouse.silver")
    sql("DESCRIBE lakehouse.silver.orders")
    sql("DESCRIBE lakehouse.silver.users")
    section("Query the silver layer")
    sql("SELECT count(*) AS orders FROM lakehouse.silver.orders")
    sql("SELECT count(*) AS users FROM lakehouse.silver.users")
    sql("""SELECT state, count(*) AS users, count_if(city IS NULL) AS missing_city
           FROM lakehouse.silver.users GROUP BY state ORDER BY users DESC LIMIT 10""")
    sql("""SELECT count(*) AS orphan_orders FROM lakehouse.silver.orders AS o
           LEFT JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id WHERE u.user_id IS NULL""")
    section("Iceberg metadata")
    sql('SELECT snapshot_id, committed_at, operation FROM lakehouse.silver."orders$snapshots" ORDER BY committed_at')
    sql('SELECT file_path, file_format, record_count, file_size_in_bytes FROM lakehouse.silver."orders$files"')
    sql('SELECT * FROM lakehouse.silver."orders$history"')
    section("Query plan and execution")
    q = """SELECT u.state, count(*) AS orders FROM lakehouse.silver.orders AS o
           JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id GROUP BY u.state"""
    print(sql(f"EXPLAIN (TYPE DISTRIBUTED) {q}", quiet=True).iloc[0, 0])
    print(sql(f"EXPLAIN ANALYZE {q}", quiet=True).iloc[0, 0])
    try_sql("""SELECT query_id, state, date_diff('millisecond', created, coalesce("end", current_timestamp)) AS elapsed_ms,
               substr(query, 1, 60) AS query FROM system.runtime.queries ORDER BY created DESC LIMIT 5""")
    section("Gold layer")
    sql("CREATE SCHEMA IF NOT EXISTS lakehouse.gold")
    for t in ["orders_by_state_month", "top_products", "user_activity", "dim_user", "dim_product", "dim_date",
              "fact_orders", "orders_by_state_month_part", "cohorts"]:
        sql(f"DROP TABLE IF EXISTS lakehouse.gold.{t}", quiet=True)  # makes the script re-runnable
    sql("""CREATE TABLE lakehouse.gold.orders_by_state_month AS
           SELECT u.state, date_trunc('month', o.ordered_at) AS month, count(*) AS orders,
                  sum(o.quantity) AS units, count(DISTINCT o.user_id) AS buyers
           FROM lakehouse.silver.orders AS o JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
           GROUP BY 1, 2""")
    sql("SELECT * FROM lakehouse.gold.orders_by_state_month ORDER BY month, state LIMIT 10")
    sql("""CREATE TABLE lakehouse.gold.top_products AS
           SELECT product, count(*) AS orders, sum(quantity) AS units,
                  rank() OVER (ORDER BY sum(quantity) DESC) AS units_rank
           FROM lakehouse.silver.orders GROUP BY product""")
    sql("SELECT * FROM lakehouse.gold.top_products ORDER BY units_rank LIMIT 10")
    sql("""CREATE TABLE lakehouse.gold.user_activity AS
           SELECT u.user_id, u.state, date_diff('year', u.birthdate, current_date) AS age,
                  count(o.order_id) AS orders, coalesce(sum(o.quantity), 0) AS units,
                  min(o.ordered_at) AS first_order_at, max(o.ordered_at) AS last_order_at
           FROM lakehouse.silver.users AS u LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
           GROUP BY u.user_id, u.state, u.birthdate""")
    sql("SELECT * FROM lakehouse.gold.user_activity ORDER BY orders DESC LIMIT 10")
    sql("SHOW TABLES FROM lakehouse.gold")
    sql('SELECT file_path, record_count, file_size_in_bytes FROM lakehouse.gold."top_products$files"')
    section("Validation")
    silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders", quiet=True).iloc[0, 0]
    gold_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.orders_by_state_month", quiet=True).iloc[0, 0]
    product_units = sql("SELECT sum(units) AS v FROM lakehouse.gold.top_products", quiet=True).iloc[0, 0]
    assert silver_units == gold_units and silver_units == product_units
    silver_users = sql("SELECT count(*) AS v FROM lakehouse.silver.users", quiet=True).iloc[0, 0]
    gold_users = sql("SELECT count(*) AS v FROM lakehouse.gold.user_activity", quiet=True).iloc[0, 0]
    silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders", quiet=True).iloc[0, 0]
    gold_orders = sql("SELECT sum(orders) AS v FROM lakehouse.gold.user_activity", quiet=True).iloc[0, 0]
    assert silver_users == gold_users and silver_orders == gold_orders
    print(f"Validation OK: units {silver_units}, users {silver_users}, orders {silver_orders}")
    section("Refresh a gold table")
    sql("DELETE FROM lakehouse.gold.top_products")
    sql("""INSERT INTO lakehouse.gold.top_products
           SELECT product, count(*), sum(quantity), rank() OVER (ORDER BY sum(quantity) DESC)
           FROM lakehouse.silver.orders GROUP BY product""")
    sql('SELECT snapshot_id, committed_at, operation FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at')
    first = sql('SELECT snapshot_id FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at LIMIT 1', quiet=True).iloc[0, 0]
    sql(f"SELECT count(*) AS products FROM lakehouse.gold.top_products FOR VERSION AS OF {first}")
    sql("SELECT count(*) AS products FROM lakehouse.gold.top_products")

if part in ("all", "star"):
    section("LAB 3 - Star schema: dimensions")
    sql("""CREATE TABLE lakehouse.gold.dim_user AS
           SELECT row_number() OVER (ORDER BY user_id) AS user_key,
                  user_id, username, name, sex, birthdate, city, state, zip_code
           FROM lakehouse.silver.users""")
    sql("""CREATE TABLE lakehouse.gold.dim_product AS
           SELECT row_number() OVER (ORDER BY product) AS product_key, product
           FROM (SELECT DISTINCT product FROM lakehouse.silver.orders)""")
    first_day, last_day = sql("""SELECT CAST(min(ordered_at) AS date) AS first_day, CAST(max(ordered_at) AS date) AS last_day
                                 FROM lakehouse.silver.orders""").iloc[0]
    sql(f"""CREATE TABLE lakehouse.gold.dim_date AS
            SELECT CAST(date_format(CAST(d AS timestamp), '%Y%m%d') AS integer) AS date_key, d AS full_date,
                   year(d) AS year, quarter(d) AS quarter, month(d) AS month,
                   date_format(CAST(d AS timestamp), '%M') AS month_name, day_of_week(d) AS day_of_week,
                   day_of_week(d) IN (6, 7) AS is_weekend
            FROM UNNEST(sequence(DATE '{first_day}', DATE '{last_day}', INTERVAL '1' DAY)) AS t(d)""")
    section("Fact table")
    sql("""CREATE TABLE lakehouse.gold.fact_orders AS
           SELECT o.order_id, u.user_key, p.product_key,
                  CAST(date_format(o.ordered_at, '%Y%m%d') AS integer) AS date_key, o.ordered_at, o.quantity
           FROM lakehouse.silver.orders AS o
           LEFT JOIN lakehouse.gold.dim_user AS u ON u.user_id = o.user_id
           LEFT JOIN lakehouse.gold.dim_product AS p ON p.product = o.product""")
    sql("""SELECT 'dim_user' AS table_name, count(*) AS row_count FROM lakehouse.gold.dim_user
           UNION ALL SELECT 'dim_product', count(*) FROM lakehouse.gold.dim_product
           UNION ALL SELECT 'dim_date', count(*) FROM lakehouse.gold.dim_date
           UNION ALL SELECT 'fact_orders', count(*) FROM lakehouse.gold.fact_orders""")
    section("Query the star")
    sql("""SELECT d.year, u.state, p.product, count(*) AS orders, sum(f.quantity) AS units
           FROM lakehouse.gold.fact_orders AS f
           JOIN lakehouse.gold.dim_date AS d ON d.date_key = f.date_key
           JOIN lakehouse.gold.dim_user AS u ON u.user_key = f.user_key
           JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
           GROUP BY d.year, u.state, p.product ORDER BY units DESC LIMIT 10""")
    star = sql("""SELECT u.state, d.year, d.month, count(*) AS orders, sum(f.quantity) AS units,
                         count(DISTINCT f.user_key) AS buyers
                  FROM lakehouse.gold.fact_orders AS f
                  JOIN lakehouse.gold.dim_date AS d ON d.date_key = f.date_key
                  JOIN lakehouse.gold.dim_user AS u ON u.user_key = f.user_key
                  GROUP BY u.state, d.year, d.month ORDER BY d.year, d.month, u.state LIMIT 10""")
    agg = sql("""SELECT state, year(month) AS year, month(month) AS month, orders, units, buyers
                 FROM lakehouse.gold.orders_by_state_month ORDER BY month, state LIMIT 10""")
    print("star query == orders_by_state_month (first 10 rows):", star.values.tolist() == agg.values.tolist())
    section("Validation of the star")
    silver_orders = sql("SELECT count(*) AS v FROM lakehouse.silver.orders", quiet=True).iloc[0, 0]
    fact_orders = sql("SELECT count(*) AS v FROM lakehouse.gold.fact_orders", quiet=True).iloc[0, 0]
    silver_units = sql("SELECT sum(quantity) AS v FROM lakehouse.silver.orders", quiet=True).iloc[0, 0]
    fact_units = sql("SELECT sum(quantity) AS v FROM lakehouse.gold.fact_orders", quiet=True).iloc[0, 0]
    assert silver_orders == fact_orders, f"{silver_orders} != {fact_orders}"
    assert silver_units == fact_units, f"{silver_units} != {fact_units}"
    unmatched = sql("""SELECT count(*) AS v FROM lakehouse.gold.fact_orders AS f
                       LEFT JOIN lakehouse.gold.dim_user AS u ON u.user_key = f.user_key
                       LEFT JOIN lakehouse.gold.dim_product AS p ON p.product_key = f.product_key
                       LEFT JOIN lakehouse.gold.dim_date AS d ON d.date_key = f.date_key
                       WHERE u.user_key IS NULL OR p.product_key IS NULL OR d.date_key IS NULL""", quiet=True).iloc[0, 0]
    assert unmatched == 0, f"{unmatched} orders without a complete dimension row"
    print(f"Star validation OK: {fact_orders} orders, {fact_units} units, 0 unmatched")

    section("Exercise 1: partitioned table")
    sql("""CREATE TABLE lakehouse.gold.orders_by_state_month_part WITH (partitioning = ARRAY['month(month)']) AS
           SELECT * FROM lakehouse.gold.orders_by_state_month""")
    sql('SELECT count(*) AS files, sum(record_count) AS rows FROM lakehouse.gold."orders_by_state_month$files"')
    sql('SELECT count(*) AS files, sum(record_count) AS rows FROM lakehouse.gold."orders_by_state_month_part$files"')
    m = sql("SELECT min(month) AS m FROM lakehouse.gold.orders_by_state_month", quiet=True).iloc[0, 0]
    for t in ["orders_by_state_month", "orders_by_state_month_part"]:
        plan = sql(f"EXPLAIN ANALYZE SELECT sum(units) FROM lakehouse.gold.{t} WHERE month = TIMESTAMP '{m}'", quiet=True).iloc[0, 0]
        print(t, "->", [line.strip() for line in plan.splitlines() if "Input:" in line][:3])
    section("Exercise 2: cohorts by decade of birth")
    sql("""CREATE TABLE lakehouse.gold.cohorts AS
           SELECT (year(u.birthdate) / 10) * 10 AS birth_decade, count(DISTINCT u.user_id) AS users,
                  count(o.order_id) AS orders, round(avg(o.quantity), 2) AS avg_units_per_order
           FROM lakehouse.silver.users AS u LEFT JOIN lakehouse.silver.orders AS o ON o.user_id = u.user_id
           GROUP BY 1""")
    sql("SELECT * FROM lakehouse.gold.cohorts ORDER BY birth_decade")
    section("Exercise 3: append an order, MERGE the gold table, time travel")
    before = sql('SELECT snapshot_id FROM lakehouse.gold."orders_by_state_month$snapshots" ORDER BY committed_at DESC LIMIT 1', quiet=True).iloc[0, 0]
    sql("""INSERT INTO lakehouse.silver.orders
           SELECT 'ex3-' || CAST(uuid() AS varchar), user_id, ordered_at, 2, product
           FROM lakehouse.silver.orders ORDER BY ordered_at LIMIT 1""")
    sql("""MERGE INTO lakehouse.gold.orders_by_state_month AS g
           USING (SELECT u.state, date_trunc('month', o.ordered_at) AS month, count(*) AS orders,
                         sum(o.quantity) AS units, count(DISTINCT o.user_id) AS buyers
                  FROM lakehouse.silver.orders AS o JOIN lakehouse.silver.users AS u ON u.user_id = o.user_id
                  GROUP BY 1, 2) AS s
           ON g.state = s.state AND g.month = s.month
           WHEN MATCHED AND (g.orders <> s.orders OR g.units <> s.units OR g.buyers <> s.buyers)
             THEN UPDATE SET orders = s.orders, units = s.units, buyers = s.buyers
           WHEN NOT MATCHED THEN INSERT (state, month, orders, units, buyers) VALUES (s.state, s.month, s.orders, s.units, s.buyers)""")
    sql(f"SELECT sum(orders) AS orders_before FROM lakehouse.gold.orders_by_state_month FOR VERSION AS OF {before}")
    sql("SELECT sum(orders) AS orders_now FROM lakehouse.gold.orders_by_state_month")
    sql('SELECT snapshot_id, committed_at, operation FROM lakehouse.gold."orders_by_state_month$snapshots" ORDER BY committed_at')
    section("Exercise 4: optimize")
    sql('SELECT count(*) AS files FROM lakehouse.gold."top_products$files"')
    sql("ALTER TABLE lakehouse.gold.top_products EXECUTE optimize")
    sql('SELECT snapshot_id, committed_at, operation FROM lakehouse.gold."top_products$snapshots" ORDER BY committed_at')
    sql('SELECT count(*) AS files FROM lakehouse.gold."top_products$files"')
    section("Restore silver.orders (remove the order appended by exercise 3)")
    sql("DELETE FROM lakehouse.silver.orders WHERE order_id LIKE 'ex3-%'")
    sql("SELECT count(*) AS orders FROM lakehouse.silver.orders")

conn.close()
