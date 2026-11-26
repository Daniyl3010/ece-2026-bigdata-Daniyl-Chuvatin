#!/usr/bin/env bash
# Lab 10 / lab-2 (gold) and lab-3 (star schema) with Trino, executed on Onyxia. Output in lab-trino.log.
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
export TRINO_HOST=trino TRINO_PORT=8080 TRINO_USER=$KUBERNETES_NAMESPACE
(cd .. && uv add -q trino pandas) 2>&1 | tail -n 2
{
echo "# Lab Trino - $(date -u)"
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'curl -s http://trino:8080/v1/info'
run 'uv run python lab_trino.py all'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/warehouse/gold/" --recursive | awk "{print \$4}" | head -n 40'
rm -rf lab_trino
run 'aws s3 --profile default sync "s3://$LAB_BUCKET_NAME/warehouse/gold" ./lab_trino/gold/ --exclude "*/data/*" --only-show-errors && find lab_trino -type f | wc -l'
echo "# END"
} 2>&1 | mask | tee lab-trino.log
