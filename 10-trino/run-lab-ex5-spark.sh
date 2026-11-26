#!/usr/bin/env bash
# Lab 10 / lab-3, exercise 5: same aggregation as gold.orders_by_state_month, computed by Spark (PySpark 4.1 +
# Iceberg) connected to Polaris as principal dev. Output in lab-ex5-spark.log.
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")/../09-polaris"
source ../07-sparksql-and-dataframes/iceberg-package.sh
eval "$(aws configure export-credentials --profile default --format env)"
export POLARIS_URI="http://polaris:8181" POLARIS_CATALOG="$LAB_BUCKET_NAME" AWS_REGION="us-east-1"
set -a; . /home/onyxia/.polaris-credentials.env; set +a
{
echo "# Lab Trino ex. 5 (Spark) - $(date -u)"
run 'spark-submit --master local[2] --driver-memory 512m --packages $ICEBERG_PACKAGE lab_polaris.py trino-ex5 2>&1 | grep -vE "WARN|INFO|Ivy|:: |found org|downloading|artifacts|confs:|^\s*$|\-\-\-\-|module|default|SLF4J"'
echo "# END"
} 2>&1 | mask | tee ../10-trino/lab-ex5-spark.log
