#!/usr/bin/env bash
# Lab 10 / Trino deployment: the bash blocks of the lab page are executed in order (statefulset patch skipped,
# credential printing skipped, teardown skipped). Output in lab-1-deployment.log.
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
MD=/home/onyxia/work/course/10.trino/lab-1-deployment.md
eval "$(aws configure export-credentials --profile default --format env)"
{
echo "# Lab Trino deployment - $(date -u)"
for i in 1 2 3 5 7 8 9 10; do
  python3 ../mdblocks.py "$MD" bash $i | sed 's/<git-repo-name>/ece-2026-bigdata-Daniyl-Chuvatin/; s#^source /home/onyxia/.polaris-credentials.env#set -a; source /home/onyxia/.polaris-credentials.env; set +a#' > block.sh
  echo; echo "### lab block $i"; grep -vE '^ {2,}|^(YAML|  )' block.sh | sed 's/^/$ /' | head -n 12
  source block.sh > block.out 2>&1
  grep -v CREDENTIAL= block.out | grep -vF -e "${POLARIS_DEV_CREDENTIAL:-@@}" -e "${POLARIS_ANALYST_CREDENTIAL:-@@}" | cut -c1-200
done
rm -f block.sh block.out
run 'kubectl get pods,svc | cut -c1-120'
run 'helm list'
echo "# END"
} 2>&1 | mask | tee lab-1-deployment.log
