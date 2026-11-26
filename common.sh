# Helpers shared by the lab scripts (sourced)
export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
REPO=/home/onyxia/work/ece-2026-bigdata-Daniyl-Chuvatin
# Mask credentials in logs (access keys, session tokens, presigned URL params)
mask() { sed -E -e 's/(ASIA|AKIA)[A-Za-z0-9]{12,}/\1****MASKED****/g' \
  -e 's/eyJ[A-Za-z0-9_.-]{20,}/****TOKEN****/g' \
  -e 's/(X-Amz-(Signature|Credential|Security-Token)=)[^&" ]+/\1****/g' \
  -e 's/(aws_secret_access_key|AWS_SECRET_ACCESS_KEY|SecretAccessKey)([ =:"]+)[^ "]+/\1\2****/g'; }
# Print and run a command, keep going on error
run() { echo; echo "\$ $*"; eval "$@" 2>&1; echo "[exit=$?]"; }
