# Iceberg Spark runtime used by the Spark scripts of modules 07-09 (sourced).
# The image ships Spark 4.3.0, but the only Iceberg runtime published for Spark 4.x/Scala 2.13 is
# iceberg-spark-runtime-4.1 (1.11.0, 1.12.0). With Spark 4.3, CREATE NAMESPACE fails with:
#   java.lang.IncompatibleClassChangeError: class org.apache.iceberg.spark.source.SparkView can not implement
#   org.apache.spark.sql.connector.catalog.View, because it is not an interface
# so these labs run on PySpark 4.1 installed in a separate venv (../setup-spark41.sh), which matches the runtime.
export ICEBERG_PACKAGE="${ICEBERG_PACKAGE:-org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0}"
SPARK41_VENV="${SPARK41_VENV:-$HOME/work/.spark41}"
if [ -x "$SPARK41_VENV/bin/python" ]; then
  unset PYTHONPATH  # the image puts /opt/spark/python (Spark 4.3) first
  export PYSPARK_PYTHON="$SPARK41_VENV/bin/python"
  export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"
  export SPARK_HOME="$("$PYSPARK_PYTHON" -c 'import os, pyspark; print(os.path.dirname(pyspark.__file__))')"
  export PATH="$SPARK41_VENV/bin:$PATH"
  # Low-memory JVM settings (see ../spark-conf/spark-defaults.conf)
  export SPARK_CONF_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../spark-conf" && pwd)"
  export MALLOC_ARENA_MAX=2
else
  echo "WARNING: $SPARK41_VENV not found, run setup-spark41.sh (Spark 4.3 of the image is not compatible)" >&2
fi
