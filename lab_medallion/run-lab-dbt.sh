#!/usr/bin/env bash
# Lab 05 / lab-dbt executed on Onyxia. Output in lab-dbt.log (credentials masked).
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
{
echo "# Lab dbt - $(date -u)"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
(cd .. && uv add -q dbt-duckdb) 2>&1 | tail -n 3
run 'uv run dbt --version'
grep -q '^target/$' ../.gitignore || printf 'target/\ndbt_packages/\nlogs/\n*.duckdb\n' >> ../.gitignore
rm -f lab_medallion.duckdb
run 'find . -type f -not -path "./target/*" -not -path "./logs/*" | sort'
run 'uv run dbt debug'
## Bronze sources
run "uv run dbt show -q --limit 3 --inline \"select uuid, user_uuid, date, quantity, product from {{ source('bronze', 'orders') }}\""
run "uv run dbt show -q --limit 3 --inline \"select address from {{ source('bronze', 'users') }}\" --output json"
## Seeds (reference data for the relationships and ZIP tests)
run 'uv run dbt seed'
## Silver models
run 'uv run dbt run --select silver'
run 'cat target/compiled/lab_medallion/models/silver/stg_users.sql'
run 'head -n 5 target/run/lab_medallion/models/silver/stg_users.sql'
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT table_schema, table_name, table_type FROM information_schema.tables ORDER BY ALL;"'
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT username, username_normalized, street, city, state, zip_code FROM main_silver.stg_users LIMIT 3;"'
run 'duckdb -readonly lab_medallion.duckdb -c "DESCRIBE main_silver.stg_orders;"'
## Tests
run 'uv run dbt test --select silver'
run 'uv run dbt test --select silver --store-failures'
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT table_name FROM information_schema.tables WHERE table_schema = '"'"'main_dbt_test__audit'"'"' ORDER BY 1;"'
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT * FROM main_dbt_test__audit.assert_users_zip_matches_state LIMIT 5;"'
# Exercise 3: number of birthdates later than the first order (the 'FAIL N' of the original test)
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT birthdate_is_valid, count(*) AS users FROM main_silver.stg_users GROUP BY ALL ORDER BY ALL;"'
## Full pipeline
rm -f lab_medallion.duckdb
run 'uv run dbt build'
run 'uv run dbt ls -q --resource-type model'
run 'uv run dbt ls -q --resource-type source model --select +stg_orders'
run 'uv run dbt docs generate --static && ls -l target/static_index.html'
## Export the silver layer to Parquet
run "duckdb lab_medallion.duckdb -c \"COPY (SELECT * FROM main_silver.stg_users) TO 's3://\$LAB_BUCKET_NAME/silver/dbt/users.parquet' (FORMAT parquet);\""
run "duckdb lab_medallion.duckdb -c \"COPY (SELECT * FROM main_silver.stg_orders) TO 's3://\$LAB_BUCKET_NAME/silver/dbt/orders.parquet' (FORMAT parquet);\""
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/silver/dbt/"'
run "duckdb lab_medallion.duckdb -c \"SELECT username, sex, city, state FROM read_parquet('s3://\$LAB_BUCKET_NAME/silver/dbt/users.parquet') LIMIT 10;\""
run "duckdb lab_medallion.duckdb -c \"SELECT sex, count(*) AS users FROM read_parquet('s3://\$LAB_BUCKET_NAME/silver/dbt/users.parquet') GROUP BY sex;\""
# Exercise: compare orders.parquet with the stg_orders view (EXCEPT both ways returns 0 rows when identical)
run "duckdb lab_medallion.duckdb -c \"SELECT (SELECT count(*) FROM read_parquet('s3://\$LAB_BUCKET_NAME/silver/dbt/orders.parquet')) AS parquet_rows, (SELECT count(*) FROM main_silver.stg_orders) AS view_rows, (SELECT count(*) FROM (FROM main_silver.stg_orders EXCEPT FROM read_parquet('s3://\$LAB_BUCKET_NAME/silver/dbt/orders.parquet'))) AS diff_rows;\""
## Exercise 5: materialization experiment (table instead of view)
sed -i 's/+materialized: view/+materialized: table/' dbt_project.yml
run 'uv run dbt build --select silver'
run 'duckdb -readonly lab_medallion.duckdb -c "SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema = '"'"'main_silver'"'"' ORDER BY ALL;"'
run 'ls -lh lab_medallion.duckdb'
sed -i 's/+materialized: table/+materialized: view/' dbt_project.yml
run 'uv run dbt build --select silver'
run 'ls -lh lab_medallion.duckdb'
run 'grep materialized dbt_project.yml'
echo "# END"
} 2>&1 | mask | tee lab-dbt.log
