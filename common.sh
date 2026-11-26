# Helpers shared by the lab scripts (sourced)
export S3_ENDPOINT_URL="${S3_ENDPOINT_URL:-https://$AWS_S3_ENDPOINT}"
export LAB_BUCKET_NAME="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
REPO=/home/onyxia/work/ece-2026-bigdata-Daniyl-Chuvatin
# Mask credentials in logs (access keys, session tokens, presigned URL params)
mask() { sed -u -E -e 's/(ASIA|AKIA)[A-Za-z0-9]{12,}/\1****MASKED****/g' \
  -e 's/eyJ[A-Za-z0-9_.-]{20,}/****TOKEN****/g' -e 's/[0-9a-f]{16}:[0-9a-f]{32}/****:****/g' \
  -e 's/(X-Amz-(Signature|Credential|Security-Token)=)[^&" ]+/\1****/g' \
  -e 's/(aws_secret_access_key|AWS_SECRET_ACCESS_KEY|SecretAccessKey)([ =:"]+)[^ "]+/\1\2****/g'; }
# Print and run a command, keep going on error
run() { echo; echo "\$ $*"; eval "$@" 2>&1; echo "[exit=$?]"; }
# Keep the 'default' AWS profile in sync with the credentials of the service (renewed when the pod restarts)
if [ -n "$AWS_ACCESS_KEY_ID" ] && [ "$(aws configure get aws_access_key_id --profile default 2>/dev/null)" != "$AWS_ACCESS_KEY_ID" ]; then
  aws configure set aws_access_key_id "$AWS_ACCESS_KEY_ID" --profile default
  aws configure set aws_secret_access_key "$AWS_SECRET_ACCESS_KEY" --profile default
  aws configure set aws_session_token "$AWS_SESSION_TOKEN" --profile default
  aws configure set region us-east-1 --profile default
  aws configure set endpoint_url "https://$AWS_S3_ENDPOINT" --profile default
  aws configure set s3.addressing_style path --profile default
fi
