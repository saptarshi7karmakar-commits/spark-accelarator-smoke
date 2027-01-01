# Spark Accelerator Smoke Tests — Reference Details

Detailed documentation for [harness.py](harness.py), [run_matrix.sh](run_matrix.sh), and [../Dockerfile](../Dockerfile). For the concise overview see [../README.md](../README.md); for recorded run results see [SUMMARY.md](SUMMARY.md).

## How It Works

[harness.py](harness.py) runs **one engine per process** (plugins, JARs, and memory settings are passed via `spark-submit`, never hardcoded in the script):

1. **Aggregation check:** Runs a Parquet read + grouped aggregation query across `--warmups` + `--runs` iterations:
   ```python
   df = (spark.read.parquet(args.input).groupBy("region")
         .agg(F.count("*").alias("cnt"), F.sum("amount").alias("total")))
   rows = df.collect()
   ```
   Sorted stringified rows are compared against the Vanilla Spark baseline (`vanilla_arm64_ansi_on` for `arm64`, `vanilla_ansi_on` for `amd64`).
2. **Plan parsing & operator classification:** Extracts the `== Final Plan ==` section of `df._jdf.queryExecution().executedPlan().toString()`, strips wrapper nodes (`AdaptiveSparkPlan`, `ResultQueryStage`, `ShuffleQueryStage`, `BroadcastQueryStage`, `TableCacheQueryStage`, `AQEShuffleRead`, `InputAdapter`, `ReusedExchange`), and classifies each remaining operator with:
   ```python
   "Comet" in op or "Transformer" in op or "Velox" in op or op == "ColumnarExchange"
   ```
3. **ANSI error-behavior checks (`--ansi-checks`):** Tests six runtime error paths using non-equality predicates over Parquet columns (and, for the join+agg cases, a second dimension Parquet dataset `--dim-input` with a `merge` join hint) so Catalyst cannot constant-fold them on the driver:
   - **`overflow`:** `min(amount + 9223372036854775807)` where `amount > 0`
     - `ansi=true` → expects `ARITHMETIC_OVERFLOW` error
     - `ansi=false` → expects `"-9223372036854775808"`
   - **`divide_by_zero`:** `max(cast(amount as double) / cast(region as double))` where `region < 1 AND amount > 0`
     - `ansi=true` → expects `DIVIDE_BY_ZERO` error
     - `ansi=false` → expects `null`
   - **`invalid_cast`:** `max(cast(concat(cast(amount as string), 'x') as int))` where `amount > 0`
     - `ansi=true` → expects `CAST_INVALID_INPUT` error
     - `ansi=false` → expects `null`
   - **`overflow_join_agg`:** Sort-merge join `base` (`amount > 0`) with `dim` on `region`, then `groupBy("region").agg(min(amount + offset_val))`
     - `ansi=true` → expects `ARITHMETIC_OVERFLOW` error
     - `ansi=false` → expects `[['0', '-9223372036854775805'], ['1', '101'], ['2', '202'], ['3', '303']]`
   - **`divide_by_zero_join_agg`:** Sort-merge join `base` (`amount > 0`) with `dim` on `region`, then `groupBy("region").agg(count(v), max(v))` for `v = double(amount) / double(divisor)`
     - `ansi=true` → expects `DIVIDE_BY_ZERO` error
     - `ansi=false` → expects `[['0', '0', 'None'], ['1', '2500', '4998.5'], ['2', '2500', '2499.5'], ['3', '2500', '1999.8']]`
   - **`invalid_cast_join_agg`:** Sort-merge join `base` (`amount > 0`) with `dim` on `region`, then `groupBy("region").agg(count(v), max(v))` for `v = int(concat(code, string(amount % 10)))`
     - `ansi=true` → expects `CAST_INVALID_INPUT` error
     - `ansi=false` → expects `[['0', '0', 'None'], ['1', '2500', '109'], ['2', '2500', '208'], ['3', '2500', '309']]`

   Each check records status, error class/message (or value), pass/fail against the active ANSI mode, and the check's own `native_ops`/`jvm_ops`.
4. **Outputs:** Writes `result_<label>.json` and `plan_<label>.txt`, and prints the JSON report to stdout.

## Test Setup & Reference Dataset

- **Docker image:** `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`
- **Main dataset (`data/in`):** 10,000 rows written to Parquet with `region = id % 4` and `amount = id`
- **Dimension dataset (`data/dim`):** 4 rows (`region`, `divisor`, `code`, `offset_val`) for join+aggregation ANSI checks
- **Defaults:** 1 warmup, 5 measured iterations, ANSI checks enabled
- **Expected baseline reference rows:**
  ```json
  [
    ["0", "2500", "12495000"],
    ["1", "2500", "12497500"],
    ["2", "2500", "12500000"],
    ["3", "2500", "12502500"]
  ]
  ```

## Matrix Runner Environment Variables

[run_matrix.sh](run_matrix.sh) covers both architectures and auto-detects the current platform by default (`--suite auto`). All paths and runner settings can be overridden via environment variables:

| Env var | Default | Description |
| :--- | :--- | :--- |
| `SPARK_SUBMIT` | `/opt/spark/bin/spark-submit` | Path to `spark-submit` |
| `WORK_DIR` | `/work` | Directory containing `harness.py` and receiving outputs |
| `JARS_DIR` | `/jars` | Directory containing accelerator JARs |
| `COMET_JAR` | `$JARS_DIR/comet-spark-spark4.0_2.13-1.3.0.jar` | Comet 1.3.0 JAR |
| `COMET12_JAR` | `$JARS_DIR/comet-spark-spark4.0_2.13-1.2.0.jar` | Comet 1.2.0 JAR |
| `GLUTEN_JAR` | `$JARS_DIR/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar` | Gluten 1.8.0 Velox bundle JAR (`linux_amd64`) |
| `INPUT` | `$WORK_DIR/data/in` | Parquet input path |
| `DIM_INPUT` | `$WORK_DIR/data/dim` | Dimension Parquet input path for join+agg ANSI checks |
| `MASTER` | `local[2]` | Spark master URL |
| `WARMUPS` | `1` | Unmeasured warmup iterations |
| `RUNS` | `5` | Measured iterations |
| `ANSI_CHECKS` | `1` | Set to `0` (or pass `--no-ansi-checks`) to skip ANSI error probes |
| `SUITE` | `auto` | `auto`, `arm64`, `amd64`, or `all` |

```bash
# Auto-detect architecture (arm64: Vanilla + Comet 1.3.0 + Comet 1.2.0; amd64: Vanilla + Gluten 1.8.0)
bash spark_bench/run_matrix.sh

# Run a specific suite explicitly
bash spark_bench/run_matrix.sh --suite arm64
bash spark_bench/run_matrix.sh --suite amd64
bash spark_bench/run_matrix.sh --suite all
```

## Single-Engine Runs

Inside the built Docker image:

```bash
docker run --rm -v "$(pwd)/spark_bench:/work" spark-accel-smoke:arm64 \
  /opt/spark/bin/spark-submit --master local[2] \
  --conf spark.sql.ansi.enabled=true \
  /work/harness.py --label vanilla_arm64_ansi_on \
  --input /work/data/in --dim-input /work/data/dim --warmups 1 --runs 5 --ansi-checks
```

Or directly on a host with Spark and JARs installed:

```bash
"$SPARK_SUBMIT" \
  --master "$MASTER" \
  --conf spark.sql.ansi.enabled=true \
  spark_bench/harness.py \
  --label vanilla_ansi_on \
  --input "$INPUT" \
  --dim-input "$DIM_INPUT" \
  --warmups 1 \
  --runs 5 \
  --ansi-checks
```

## Engine Configurations

Configurations used in [run_matrix.sh](run_matrix.sh):

- **Apache DataFusion Comet (1.2.0 & 1.3.0)**
  ```text
  --jars <COMET_JAR>
  --conf spark.driver.extraClassPath=<COMET_JAR>
  --conf spark.executor.extraClassPath=<COMET_JAR>
  --conf spark.plugins=org.apache.spark.CometPlugin
  --conf spark.comet.enabled=true
  --conf spark.comet.exec.enabled=true
  --conf spark.comet.explain.fallback.enabled=true
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
  ```
- **Apache Gluten (1.8.0, Velox backend, `linux_amd64`)**
  ```text
  --jars <GLUTEN_JAR>
  --conf spark.driver.extraClassPath=<GLUTEN_JAR>
  --conf spark.executor.extraClassPath=<GLUTEN_JAR>
  --conf spark.plugins=org.apache.gluten.GlutenPlugin
  --conf spark.shuffle.manager=org.apache.spark.shuffle.sort.ColumnarShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
  ```
  To keep Gluten executing natively when `spark.sql.ansi.enabled=true`, pass `--conf spark.gluten.sql.ansiFallback.enabled=false`.

## Harness CLI Arguments

| Argument | Required | Default | Description |
| :--- | :---: | ---: | :--- |
| `--label` | Yes | — | Run identifier used for output filenames and Spark app name |
| `--input` | Yes | — | Path to input Parquet dataset |
| `--dim-input` | No | `None` | Optional path to dimension Parquet dataset for join+agg ANSI checks |
| `--warmups` | No | `1` | Number of unmeasured warmup iterations |
| `--runs` | No | `5` | Number of timed iterations (median reported) |
| `--ansi-checks` | No | `false` | Run scalar and join+agg overflow, divide-by-zero, and invalid-cast ANSI probes |

## Output Schema

Each run writes:

- `result_<label>.json`:
  ```json
  {
    "label": "<label>",
    "spark": "4.0.5",
    "ansi": "true",
    "plugins": "<spark.plugins>",
    "median_s": 0.0,
    "all_s": [0.0],
    "native_ops": [],
    "jvm_ops": [],
    "rows": [["0", "2500", "12495000"], "..."],
    "ansi_checks": {
      "overflow": {
        "status": "error",
        "value": null,
        "error_class": "ARITHMETIC_OVERFLOW",
        "error_message": "...",
        "expected": "error:ARITHMETIC_OVERFLOW",
        "passed": true,
        "native_ops": [],
        "jvm_ops": []
      },
      "divide_by_zero": { "...": "..." },
      "invalid_cast": { "...": "..." },
      "overflow_join_agg": { "...": "..." },
      "divide_by_zero_join_agg": { "...": "..." },
      "invalid_cast_join_agg": { "...": "..." }
    }
  }
  ```
  (`ansi_checks` is included when `--ansi-checks` is passed.)
- `plan_<label>.txt`: Full string output of `executedPlan()` (both `== Final Plan ==` and `== Initial Plan ==`).
