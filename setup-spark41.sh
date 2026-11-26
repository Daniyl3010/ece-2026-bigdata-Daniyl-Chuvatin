#!/usr/bin/env bash
# Installs PySpark 4.1 in ~/work/.spark41 (outside the repo) for the Iceberg labs (modules 07-09).
# Reason: the vscode-pyspark image ships Spark 4.3.0 and no iceberg-spark-runtime exists yet for Spark > 4.1.
# The S3A connector (hadoop-aws + AWS SDK bundle) and the Hadoop client of the image are reused.
set -euo pipefail
unset PYTHONPATH  # the image puts /opt/spark/python (Spark 4.3) first
# The Python interpreter downloaded by uv must also live on the persistent volume (~/work): the rest of the home
# folder is reset when the pod is recreated, which would leave the venv with a dangling bin/python.
export UV_PYTHON_INSTALL_DIR="${UV_PYTHON_INSTALL_DIR:-$HOME/work/.uv-python}"
VENV="${SPARK41_VENV:-$HOME/work/.spark41}"
uv venv -q --clear "$VENV"
uv pip install -q --python "$VENV/bin/python" 'pyspark>=4.1,<4.2' pandas pyarrow
P="$("$VENV/bin/python" -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')"
# Replace the Hadoop client of the wheel by the one of the image, to match hadoop-aws
rm -f "$P"/jars/hadoop-client-api-*.jar "$P"/jars/hadoop-client-runtime-*.jar
cp /opt/spark/jars/hadoop-client-api-*.jar /opt/spark/jars/hadoop-client-runtime-*.jar \
   /opt/spark/jars/hadoop-aws-*.jar /opt/spark/jars/bundle-*.jar \
   /opt/spark/jars/analyticsaccelerator-s3-*.jar /opt/spark/jars/wildfly-openssl-*.jar "$P/jars/"
"$VENV/bin/python" -c 'import pyspark; print("PySpark", pyspark.__version__)'
ls "$P/jars" | grep -E 'hadoop|bundle|analytics|wildfly'
