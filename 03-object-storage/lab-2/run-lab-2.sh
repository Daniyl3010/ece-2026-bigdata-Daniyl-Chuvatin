#!/usr/bin/env bash
# Lab 03 / lab-2-s3 executed on Onyxia (vscode-pyspark). Output logged in lab-2.log (credentials masked).
source "$(dirname "$0")/../../common.sh"
cd "$(dirname "$0")"
{
echo "# Lab 2 S3 - $(date -u)"
run 'aws configure list --profile default'
run 'echo "$S3_ENDPOINT_URL $LAB_BUCKET_NAME"'
run 'aws s3 --profile default ls | grep "$LAB_BUCKET_NAME"'
## s5cmd
if ! command -v s5cmd >/dev/null; then
 ( set -e
  V=$(curl -s https://api.github.com/repos/peak/s5cmd/releases/latest | jq -r '.tag_name | .[1:]')
  F="s5cmd_${V}_Linux-64bit.tar.gz"; U="https://github.com/peak/s5cmd/releases/download/v${V}"
  T=$(mktemp -d); cd "$T"; curl -fsSLO "$U/$F"; curl -fsSLO "$U/s5cmd_checksums.txt"
  grep " ${F}$" s5cmd_checksums.txt | sha256sum -c; mkdir -p ~/.local/bin; tar -xf "$F" -C ~/.local/bin s5cmd; rm -rf "$T" )
fi
export PATH="$HOME/.local/bin:$PATH"
run 's5cmd version'
## Upload / list / download / move / delete
run 'uv run dataset-users -o csv > users.csv && wc -l users.csv'
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 's5cmd --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/" --recursive'
run 'aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/bronze/users.csv" ./users_downloaded.csv && diff users.csv users_downloaded.csv && echo identical'
run 'aws s3 --profile default mv "s3://$LAB_BUCKET_NAME/bronze/users.csv" "s3://$LAB_BUCKET_NAME/bronze/users_renamed.csv"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'aws s3 --profile default rm "s3://$LAB_BUCKET_NAME/bronze/users_renamed.csv"'
## Metadata
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv"'
run 'aws s3api --profile default head-object --bucket "$LAB_BUCKET_NAME" --key bronze/users.csv'
run 'md5sum users.csv'
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv" --metadata "source=dataset_users.py,version=1,rows=50"'
run 'aws s3api --profile default head-object --bucket "$LAB_BUCKET_NAME" --key bronze/users.csv | jq .Metadata'
## Presigned URLs
run 'URL=$(aws s3 --profile default presign "s3://$LAB_BUCKET_NAME/bronze/users.csv" --expires-in 300); echo "$URL"; curl -s "$URL" | head -n 3'
run 'uv run --with boto3 python -c "import os,boto3; s3=boto3.Session(profile_name=\"default\").client(\"s3\",endpoint_url=os.environ[\"S3_ENDPOINT_URL\"]); print(s3.generate_presigned_url(\"put_object\",Params={\"Bucket\":os.environ[\"LAB_BUCKET_NAME\"],\"Key\":\"bronze/upload.csv\"},ExpiresIn=300))"'
## Multipart
run 'dd if=/dev/urandom of=large_dataset.bin bs=1M count=200 status=none && ls -lh large_dataset.bin'
run 'aws s3 --profile default cp large_dataset.bin "s3://$LAB_BUCKET_NAME/large/dataset.bin" --only-show-errors'
run 'aws s3api --profile default head-object --bucket "$LAB_BUCKET_NAME" --key large/dataset.bin | jq -r .ETag'
run 'aws s3api --profile default list-multipart-uploads --bucket "$LAB_BUCKET_NAME"'
## Versioning
run 'aws s3api --profile default put-bucket-versioning --bucket "$LAB_BUCKET_NAME" --versioning-configuration Status=Enabled'
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv"'
run 'uv run dataset-users -c 40 -o csv > users_v2.csv && aws s3 --profile default cp users_v2.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv"'
run 'aws s3api --profile default list-object-versions --bucket "$LAB_BUCKET_NAME" --prefix bronze/users.csv | jq ".Versions[]? | {VersionId, IsLatest, Size, LastModified}"'
run 'VID=$(aws s3api --profile default list-object-versions --bucket "$LAB_BUCKET_NAME" --prefix bronze/users.csv | jq -r ".Versions | sort_by(.LastModified) | .[0].VersionId"); echo "oldest=$VID"; aws s3api --profile default get-object --bucket "$LAB_BUCKET_NAME" --key bronze/users.csv --version-id "$VID" users_v1.csv >/dev/null && diff -q users.csv users_v1.csv && echo "version 1 restored"'
run 'aws s3 --profile default rm "s3://$LAB_BUCKET_NAME/bronze/users.csv"'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/"'
run 'aws s3api --profile default list-object-versions --bucket "$LAB_BUCKET_NAME" --prefix bronze/users.csv | jq "{Versions: [.Versions[]? | {VersionId,IsLatest}], DeleteMarkers: [.DeleteMarkers[]? | {VersionId,IsLatest}]}"'
## Lifecycle
run 'aws s3api --profile default put-bucket-lifecycle-configuration --bucket "$LAB_BUCKET_NAME" --lifecycle-configuration file://lifecycle.json'
run 'aws s3api --profile default get-bucket-lifecycle-configuration --bucket "$LAB_BUCKET_NAME"'
## Access control
sed "s/BUCKET/$LAB_BUCKET_NAME/" policy.template.json > policy.json
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/protected.csv"'
run 'aws s3api --profile default put-bucket-policy --bucket "$LAB_BUCKET_NAME" --policy file://policy.json'
run 'aws s3 --profile default rm "s3://$LAB_BUCKET_NAME/bronze/protected.csv"'
run 'aws s3api --profile default delete-bucket-policy --bucket "$LAB_BUCKET_NAME"'
run 'aws s3api --profile default get-object-acl --bucket "$LAB_BUCKET_NAME" --key bronze/protected.csv'
## Consistency
run 'aws s3 --profile default cp users.csv "s3://$LAB_BUCKET_NAME/bronze/users.csv" && aws s3 --profile default cp "s3://$LAB_BUCKET_NAME/bronze/users.csv" /dev/null && echo "immediately available"'
## Cleanup
for prefix in bronze/ large/; do
  aws s3api --profile default list-object-versions --bucket "$LAB_BUCKET_NAME" --prefix "$prefix" --output json \
  | jq -c '{Objects: ([.Versions[]?, .DeleteMarkers[]?] | map({Key, VersionId})), Quiet: true}' > delete.json
  if [ "$(jq '.Objects | length' delete.json)" -gt 0 ]; then
    run "aws s3api --profile default delete-objects --bucket \"\$LAB_BUCKET_NAME\" --delete file://delete.json"
  fi
done
run 'aws s3api --profile default put-bucket-versioning --bucket "$LAB_BUCKET_NAME" --versioning-configuration Status=Suspended'
run 'aws s3api --profile default delete-bucket-lifecycle --bucket "$LAB_BUCKET_NAME"'
rm -f large_dataset.bin users_downloaded.csv users_v1.csv users_v2.csv delete.json
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/" --recursive'
## Kubernetes Job -> bronze layer
run 'kubectl auth can-i create jobs; kubectl auth can-i create secrets'
run 'uv run dataset-users -o csv > users.csv && uv run dataset-orders -o csv > orders.csv && ls -lh users.csv orders.csv'
kubectl delete configmap datasets s3-config --ignore-not-found >/dev/null; kubectl delete secret s3-credentials --ignore-not-found >/dev/null; kubectl delete job upload-bronze --ignore-not-found >/dev/null
run 'kubectl create configmap datasets --from-file=users.csv --from-file=orders.csv'
run 'kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile default)" --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME"'
aws configure export-credentials --profile default --format env-no-export | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
run 'kubectl create secret generic s3-credentials --from-env-file=s3.env'
rm -f s3.env
run 'kubectl apply -f job-upload-bronze.yaml'
run 'kubectl wait --for=condition=complete job/upload-bronze --timeout=240s'
run 'kubectl logs job/upload-bronze'
run 'aws s3 --profile default ls "s3://$LAB_BUCKET_NAME/bronze/" --recursive'
run 'kubectl delete -f job-upload-bronze.yaml; kubectl delete configmap datasets s3-config; kubectl delete secret s3-credentials'
rm -f users.csv orders.csv
echo "# END"
} 2>&1 | mask | tee lab-2.log
