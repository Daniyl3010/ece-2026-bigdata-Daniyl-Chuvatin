#!/usr/bin/env bash
# Lab 06 / lab-pyspark-rdd executed on Onyxia. Output in lab-rdd.log.
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
{
echo "# Lab PySpark RDD - $(date -u)"
run 'aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/bronze/users.csv" users.csv --only-show-errors && aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/bronze/orders.csv" orders.csv --only-show-errors && ls -la users.csv orders.csv'
run 'pyspark --version 2>&1 | grep -E "version|Scala" | head -n 3'
run 'spark-submit --master "local[2]" --driver-memory 512m lab_rdd.py 2>&1 | grep -vE "WARN|INFO|Ivy|^\s*$"'
rm -f users.csv orders.csv
echo "# END"
} 2>&1 | mask | tee lab-rdd.log
