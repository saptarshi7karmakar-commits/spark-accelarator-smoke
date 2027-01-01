#!/usr/bin/env bash
set -uo pipefail

SPARK_SUBMIT=/opt/spark/bin/spark-submit
COMET_JAR=/jars/comet-spark-spark4.0_2.13-1.3.0.jar
GLUTEN_JAR=/jars/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar
INPUT=/work/data/in

mkdir -p /work/data /work/logs

echo "=== [0/7] Generating parquet dataset at $INPUT ==="
cat > /tmp/gen_data.py <<'PYEOF'
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("local[2]").appName("gen-data").getOrCreate()
s.range(10000).select((F.col("id") % 4).alias("region"), F.col("id").alias("amount")) \
 .write.mode("overwrite").parquet("/work/data/in")
print("WROTE_ROWS=", s.read.parquet("/work/data/in").count())
s.stop()
PYEOF
"$SPARK_SUBMIT" --master 'local[2]' /tmp/gen_data.py > /work/logs/gen_data.log 2>&1 || {
  echo "FAILED gen_data:"; tail -n 30 /work/logs/gen_data.log; exit 1
}
grep "WROTE_ROWS=" /work/logs/gen_data.log || true

run_case() {
  local label="$1"
  shift
  echo "=== Running: $label ==="
  "$SPARK_SUBMIT" --master 'local[2]' "$@" /work/harness.py --label "$label" --input "$INPUT" \
    > "/work/logs/${label}.out" 2> "/work/logs/${label}.err"
  local rc=$?
  echo "    exit=$rc"
  if [ "$rc" -ne 0 ]; then
    echo "    FAILED ($label). Last 40 lines of stderr:"
    tail -n 40 "/work/logs/${label}.err"
  else
    cat "/work/result_${label}.json"
  fi
}

# 1-2: Vanilla Spark 4.0.5
run_case vanilla_ansi_on \
  --conf spark.sql.ansi.enabled=true

run_case vanilla_ansi_off \
  --conf spark.sql.ansi.enabled=false

# 3-4: Apache DataFusion Comet 1.3.0
COMET_CONFS=(
  --jars "$COMET_JAR"
  --conf "spark.driver.extraClassPath=$COMET_JAR"
  --conf "spark.executor.extraClassPath=$COMET_JAR"
  --conf spark.plugins=org.apache.spark.CometPlugin
  --conf spark.comet.enabled=true
  --conf spark.comet.exec.enabled=true
  --conf spark.comet.explainFallback.enabled=true
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
)
run_case comet_ansi_on "${COMET_CONFS[@]}" --conf spark.sql.ansi.enabled=true
run_case comet_ansi_off "${COMET_CONFS[@]}" --conf spark.sql.ansi.enabled=false

# 5-7: Apache Gluten 1.8.0 (Velox backend)
GLUTEN_CONFS=(
  --jars "$GLUTEN_JAR"
  --conf "spark.driver.extraClassPath=$GLUTEN_JAR"
  --conf "spark.executor.extraClassPath=$GLUTEN_JAR"
  --conf spark.plugins=org.apache.gluten.GlutenPlugin
  --conf spark.shuffle.manager=org.apache.spark.shuffle.sort.ColumnarShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
)
run_case gluten_ansi_on "${GLUTEN_CONFS[@]}" --conf spark.sql.ansi.enabled=true
run_case gluten_ansi_off "${GLUTEN_CONFS[@]}" --conf spark.sql.ansi.enabled=false
run_case gluten_ansi_on_no_fallback "${GLUTEN_CONFS[@]}" --conf spark.sql.ansi.enabled=true --conf spark.gluten.sql.ansiFallback.enabled=false

echo "=== DONE ==="
ls -la /work/result_*.json /work/plan_*.txt 2>/dev/null || true
