#!/usr/bin/env bash
# Lab 04 / lab-duckdb executed on Onyxia. Output in lab-duckdb.log (credentials masked).
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
export PATH="$HOME/.local/bin:$PATH"
{
echo "# Lab DuckDB - $(date -u)"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'command -v duckdb; duckdb --version'
run "duckdb -c \"SELECT 'Hello DuckDB' AS greeting, 21 * 2 AS answer;\""
run 'duckdb -c "SELECT name, type, provider, persistent, storage FROM duckdb_secrets();"'
printf "SET VARIABLE bucket = 's3://%s';\nSET TimeZone = 'UTC';\n" "$LAB_BUCKET_NAME" > init.sql
run 'cat init.sql'
rm -f analytics.duckdb
run 'duckdb analytics.duckdb -init init.sql < lab-duckdb.sql'
## CSV vs Parquet at scale
run 'uv run dataset-orders -u 5000 -o csv > orders_large.csv && ls -lh orders_large.csv'
run 's5cmd --profile default cp orders_large.csv "s3://$LAB_BUCKET_NAME/large/orders.csv"'
run 'duckdb analytics.duckdb -init init.sql < lab-duckdb-large.sql'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/large/"'
for query in \
  "FROM read_csv(getvariable('bucket') || '/large/orders.csv', strict_mode=false) SELECT product, sum(quantity) GROUP BY product" \
  "FROM read_parquet(getvariable('bucket') || '/large/orders.parquet') SELECT product, sum(quantity) GROUP BY product" \
  "FROM read_parquet(getvariable('bucket') || '/large/orders.parquet') SELECT count(*) WHERE date >= '2100-01-01'"
do
  echo; echo "\$ EXPLAIN ANALYZE $query"
  duckdb -init init.sql -c "SET enable_external_file_cache = false; EXPLAIN ANALYZE $query" 2>/dev/null | grep -E 'in:|#GET|Total Time'
done
## Python API
cd ..
grep -q '^\*\.duckdb$' .gitignore || printf '*.duckdb\ninit.sql\n' >> .gitignore
run 'uv add -q duckdb'
P=src/ece_2026_bigdata_daniyl_chuvatin
cp 04-sql-analytics/orders_report.py $P/orders_report.py
grep -q orders-report pyproject.toml || sed -i '/^dataset-orders = /a orders-report = "ece_2026_bigdata_daniyl_chuvatin.orders_report:main"' pyproject.toml
run 'sed -n "/project.scripts/,/^$/p" pyproject.toml'
run 'uv run orders-report'
run 'uv run orders-report -p cookie'
## Cleanup
run 'aws s3 --profile default rm "s3://$LAB_BUCKET_NAME/analytics/" --recursive --only-show-errors'
run 'aws s3 --profile default rm "s3://$LAB_BUCKET_NAME/large/" --recursive --only-show-errors'
rm -f 04-sql-analytics/orders_large.csv 04-sql-analytics/analytics.duckdb
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/" --recursive'
echo "# END"
} 2>&1 | mask | tee lab-duckdb.log
