#!/usr/bin/env bash
# Lab 08 / Iceberg introduction executed on Onyxia. Output in lab-iceberg.log (credentials masked).
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
source ../07-sparksql-and-dataframes/iceberg-package.sh
{
echo "# Lab Iceberg - $(date -u)"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/" --recursive'
run 'spark-submit --master "local[2]" --driver-memory 512m --packages "$ICEBERG_PACKAGE" lab_iceberg.py 2>&1 | grep -vE "WARN|INFO|Ivy|:: |found org|downloading|artifacts|confs:|^\s*$|\-\-\-\-|module|default"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/silver/" --recursive'
echo "# END"
} 2>&1 | mask | tee lab-iceberg.log
