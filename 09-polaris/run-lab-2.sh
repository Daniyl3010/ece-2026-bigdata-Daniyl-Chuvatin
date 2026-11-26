#!/usr/bin/env bash
# Lab 09 / lab-2 Polaris executed on Onyxia. Output in lab-2.log (credentials masked).
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
source ../07-sparksql-and-dataframes/iceberg-package.sh
eval "$(aws configure export-credentials --profile default --format env)"
export POLARIS_URI="http://polaris:8181" POLARIS_CATALOG="$LAB_BUCKET_NAME" AWS_REGION="us-east-1"
set -a; . /home/onyxia/.polaris-credentials.env; set +a
SPARK='spark-submit --master local[2] --driver-memory 512m --packages $ICEBERG_PACKAGE --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem lab_polaris.py'
F='grep -vE "WARN|INFO|Ivy|:: |found org|downloading|artifacts|confs:|^\s*$|\-\-\-\-|module|default"'
{
echo "# Lab Polaris - $(date -u)"
run 'aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/warehouse/silver/orders/metadata/version-hint.text" -'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/silver/orders/metadata/" | grep metadata.json'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/silver/orders/" --recursive | wc -l'
run "$SPARK dev 2>&1 | $F"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/silver/orders/" --recursive | wc -l'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/silver/" --recursive | awk "{print \$4}"'
run "$SPARK analyst 2>&1 | $F"
run "$SPARK dev-check 2>&1 | $F"
run 'python3 polaris_rbac.py'
set -a; . /home/onyxia/.polaris-credentials.env; set +a
run "$SPARK reader 2>&1 | $F"
## Commit the Iceberg table metadata (metadata only, no data files)
rm -rf warehouse
run 'aws s3 --profile default sync "s3://$LAB_BUCKET_NAME/warehouse/" ./warehouse/ --only-show-errors --exclude "*/data/*" && find warehouse -type f | sort'
echo "# END"
} 2>&1 | mask | tee lab-2.log
