#!/usr/bin/env bash
# Lab 09 / Polaris deployment: the bash blocks of the lab page are executed in order (statefulset patch skipped:
# it restarts the VS Code pod; teardown and principal reset skipped). Output in lab-1-deployment.log.
source "$(dirname "$0")/../common.sh"
cd "$(dirname "$0")"
MD=/home/onyxia/work/course/09.polaris/lab-1-deployment.md
eval "$(aws configure export-credentials --profile default --format env)"
python3 ../mdblocks.py "$MD" bash 10 11 12 13 14 > advanced.sh
{
echo "# Lab Polaris deployment - $(date -u)"
run 'kubectl get resourcequota -o wide | cut -c1-200'
echo; for i in 1 2 3 4 5 6 7 8 9; do
  python3 ../mdblocks.py "$MD" bash $i | sed 's/<git-repo-name>/ece-2026-bigdata-Daniyl-Chuvatin/; s#^source /home/onyxia/.polaris-credentials.env#set -a; source /home/onyxia/.polaris-credentials.env; set +a#' > block.sh
  echo; echo "### lab block $i"; grep -vE '^ {2,}|^(YAML|  )' block.sh | sed 's/^/$ /' | head -n 12
  source block.sh > block.out 2>&1
  grep -v CREDENTIAL= block.out | grep -vF -e "${POLARIS_DEV_CREDENTIAL:-@@}" -e "${POLARIS_ANALYST_CREDENTIAL:-@@}" | cut -c1-200
done
rm -f block.sh block.out
set -a; . /home/onyxia/.polaris-credentials.env; set +a
export POLARIS_URI="http://polaris:8181" API="http://polaris:8181/api/management/v1" POLARIS_CATALOG="$LAB_BUCKET_NAME"
run 'bash advanced.sh'
run 'kubectl get pods,svc,jobs | cut -c1-120'
run 'helm list'
echo "# END"
} 2>&1 | mask | tee lab-1-deployment.log
rm -f advanced.sh
