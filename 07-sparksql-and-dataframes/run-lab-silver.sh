#!/usr/bin/env bash
# Lab 07 / lab-pyspark-silver executed on Onyxia. Output in lab-silver.log (credentials masked).
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
source ./iceberg-package.sh
{
echo "# Lab PySpark silver - $(date -u)"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'pyspark --version 2>&1 | grep -E "version|Scala" | head -n 3; ls $SPARK_HOME/jars | grep -i hadoop-aws'
run 'echo "$ICEBERG_PACKAGE"'
run 'spark-submit --master "local[2]" --driver-memory 512m --packages "$ICEBERG_PACKAGE" lab_silver.py 2>&1 | grep -vE "WARN|INFO|Ivy|:: |found org|downloading|artifacts|confs:|^\s*$|\-\-\-\-|module|default"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/silver/" --recursive'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/" --recursive'
## Commit the Iceberg table metadata (data files are not versioned)
rm -rf warehouse
run 'aws s3 --profile default sync "s3://$LAB_BUCKET_NAME/warehouse/" ./warehouse/ --only-show-errors --exclude "*/data/*" && find warehouse -type f | sort'
## Compare with the dbt lab
run "duckdb -c \"SELECT 'dbt' AS engine, count(*) AS orders, sum(quantity) AS quantity FROM 's3://\$LAB_BUCKET_NAME/silver/dbt/orders.parquet' UNION ALL SELECT 'spark', count(*), sum(quantity) FROM 's3://\$LAB_BUCKET_NAME/silver/spark/orders.parquet/*.parquet'\""
run "duckdb -c \"SELECT 'dbt' AS engine, count(*) AS users FROM 's3://\$LAB_BUCKET_NAME/silver/dbt/users.parquet' UNION ALL SELECT 'spark', count(*) FROM 's3://\$LAB_BUCKET_NAME/silver/spark/users.parquet/*.parquet'\""
run "duckdb -c \"DESCRIBE SELECT * FROM 's3://\$LAB_BUCKET_NAME/silver/dbt/orders.parquet'\""
run "duckdb -c \"DESCRIBE SELECT * FROM 's3://\$LAB_BUCKET_NAME/silver/spark/orders.parquet/*.parquet'\""
echo "# END"
} 2>&1 | mask | tee lab-silver.log
