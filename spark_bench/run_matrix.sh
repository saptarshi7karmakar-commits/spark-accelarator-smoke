#!/usr/bin/env bash
set -uo pipefail

# Configurable paths and settings (defaults match the Spark Docker layout)
SPARK_SUBMIT="${SPARK_SUBMIT:-/opt/spark/bin/spark-submit}"
WORK_DIR="${WORK_DIR:-/work}"
JARS_DIR="${JARS_DIR:-/jars}"
COMET_JAR="${COMET_JAR:-$JARS_DIR/comet-spark-spark4.0_2.13-1.3.0.jar}"
COMET12_JAR="${COMET12_JAR:-$JARS_DIR/comet-spark-spark4.0_2.13-1.2.0.jar}"
GLUTEN_JAR="${GLUTEN_JAR:-$JARS_DIR/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar}"
INPUT="${INPUT:-$WORK_DIR/data/in}"
DIM_INPUT="${DIM_INPUT:-$WORK_DIR/data/dim}"
MASTER="${MASTER:-local[2]}"
WARMUPS="${WARMUPS:-1}"
RUNS="${RUNS:-5}"
ANSI_CHECKS="${ANSI_CHECKS:-1}"
SUITE="${SUITE:-auto}"

# Optional CLI flag: --suite auto|arm64|amd64|all
while [ "$#" -gt 0 ]; do
  case "$1" in
    --suite)
      SUITE="$2"
      shift 2
      ;;
    --no-ansi-checks)
      ANSI_CHECKS=0
      shift
      ;;
    *)
      echo "Unknown argument: $1" >&2
      echo "Usage: $0 [--suite auto|arm64|amd64|all] [--no-ansi-checks]" >&2
      exit 2
      ;;
  esac
done

if [ "$SUITE" = "auto" ]; then
  case "$(uname -m)" in
    aarch64|arm64) SUITE="arm64" ;;
    x86_64|amd64)  SUITE="amd64" ;;
    *)
      echo "Unsupported architecture: $(uname -m). Pass --suite arm64|amd64|all." >&2
      exit 2
      ;;
  esac
fi

mkdir -p "$WORK_DIR/data" "$WORK_DIR/logs"

echo "=== [0] Generating parquet datasets at $INPUT and $DIM_INPUT (suite=$SUITE) ==="
cat > /tmp/gen_data.py <<PYEOF
from pyspark.sql import SparkSession, functions as F
s = SparkSession.builder.master("$MASTER").appName("gen-data").getOrCreate()
s.range(10000).select((F.col("id") % 4).alias("region"), F.col("id").alias("amount")) \\
 .write.mode("overwrite").parquet("$INPUT")
dim = s.createDataFrame(
    [
        (0, 0, "0x", 9223372036854775807),
        (1, 2, "10", 100),
        (2, 4, "20", 200),
        (3, 5, "30", 300),
    ],
    ["region", "divisor", "code", "offset_val"],
)
dim.write.mode("overwrite").parquet("$DIM_INPUT")
print("WROTE_ROWS=", s.read.parquet("$INPUT").count())
print("WROTE_DIM_ROWS=", s.read.parquet("$DIM_INPUT").count())
s.stop()
PYEOF
"$SPARK_SUBMIT" --master "$MASTER" /tmp/gen_data.py > "$WORK_DIR/logs/gen_data.log" 2>&1 || {
  echo "FAILED gen_data:"; tail -n 30 "$WORK_DIR/logs/gen_data.log"; exit 1
}
grep -E "WROTE_(DIM_)?ROWS=" "$WORK_DIR/logs/gen_data.log" || true

HARNESS_ARGS=(--input "$INPUT" --dim-input "$DIM_INPUT" --warmups "$WARMUPS" --runs "$RUNS")
if [ "$ANSI_CHECKS" = "1" ]; then
  HARNESS_ARGS+=(--ansi-checks)
fi

run_case() {
  local label="$1"
  shift
  echo "=== Running: $label ==="
  "$SPARK_SUBMIT" --master "$MASTER" "$@" "$WORK_DIR/harness.py" --label "$label" "${HARNESS_ARGS[@]}" \
    > "$WORK_DIR/logs/${label}.out" 2> "$WORK_DIR/logs/${label}.err"
  local rc=$?
  echo "    exit=$rc"
  if [ "$rc" -ne 0 ]; then
    echo "    FAILED ($label). Last 40 lines of stderr:"
    tail -n 40 "$WORK_DIR/logs/${label}.err"
  else
    cat "$WORK_DIR/result_${label}.json"
  fi
}

run_comet_pair() {
  local prefix="$1"
  local jar="$2"
  local confs=(
    --jars "$jar"
    --conf "spark.driver.extraClassPath=$jar"
    --conf "spark.executor.extraClassPath=$jar"
    --conf spark.plugins=org.apache.spark.CometPlugin
    --conf spark.comet.enabled=true
    --conf spark.comet.exec.enabled=true
    --conf spark.comet.explain.fallback.enabled=true
    --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
    --conf spark.memory.offHeap.enabled=true
    --conf spark.memory.offHeap.size=2g
  )
  run_case "${prefix}_ansi_on" "${confs[@]}" --conf spark.sql.ansi.enabled=true
  run_case "${prefix}_ansi_off" "${confs[@]}" --conf spark.sql.ansi.enabled=false
}

run_arm64_suite() {
  echo "=== Running arm64 suite (Vanilla + Comet 1.3.0 + Comet 1.2.0) ==="

  # Vanilla Spark 4.0.5 (arm64)
  run_case vanilla_arm64_ansi_on --conf spark.sql.ansi.enabled=true
  run_case vanilla_arm64_ansi_off --conf spark.sql.ansi.enabled=false

  # Apache DataFusion Comet 1.3.0 (arm64)
  if [ -f "$COMET_JAR" ]; then
    run_comet_pair comet_arm64 "$COMET_JAR"
  else
    echo "    SKIPPED comet_arm64_*: missing $COMET_JAR" >&2
  fi

  # Apache DataFusion Comet 1.2.0 (arm64)
  if [ -f "$COMET12_JAR" ]; then
    run_comet_pair comet12_arm64 "$COMET12_JAR"
  else
    echo "    SKIPPED comet12_arm64_*: missing $COMET12_JAR" >&2
  fi
}

run_amd64_suite() {
  echo "=== Running amd64 suite (Vanilla + Gluten 1.8.0 Velox) ==="

  # Vanilla Spark 4.0.5 (amd64)
  run_case vanilla_ansi_on --conf spark.sql.ansi.enabled=true
  run_case vanilla_ansi_off --conf spark.sql.ansi.enabled=false

  # Apache Gluten 1.8.0 (Velox backend, amd64)
  if [ -f "$GLUTEN_JAR" ]; then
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
    run_case gluten_ansi_on_no_fallback "${GLUTEN_CONFS[@]}" \
      --conf spark.sql.ansi.enabled=true \
      --conf spark.gluten.sql.ansiFallback.enabled=false
  else
    echo "    SKIPPED gluten_*: missing $GLUTEN_JAR" >&2
  fi
}

case "$SUITE" in
  arm64) run_arm64_suite ;;
  amd64) run_amd64_suite ;;
  all)
    run_arm64_suite
    run_amd64_suite
    ;;
  *)
    echo "Invalid SUITE='$SUITE'. Use auto, arm64, amd64, or all." >&2
    exit 2
    ;;
esac

echo "=== DONE ==="
ls -la "$WORK_DIR"/result_*.json "$WORK_DIR"/plan_*.txt 2>/dev/null || true
