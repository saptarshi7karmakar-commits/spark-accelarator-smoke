# Spark Accelerator Smoke Tests (Spark 4.0.5)

Smoke-test suite for verifying native execution and output correctness across **Vanilla Spark 4.0.5**, **Apache DataFusion Comet** (1.2.0 and 1.3.0), and **Apache Gluten** (1.8.0, Velox backend) — with particular focus on Spark 4's default ANSI mode (`spark.sql.ansi.enabled=true`) and native-to-JVM operator fallbacks.

> **Note:** This is a **smoke test**, not a performance benchmark. On 10,000 rows, JVM/native scheduling and shuffle setup overhead dominate elapsed time.

## Repository Layout

```text
spark_bench/
├── harness.py          # Single-engine PySpark runner: timings, plan parsing, row verification
├── run_matrix.sh       # Generates test Parquet data and runs the engine/ANSI matrix via spark-submit
├── SUMMARY.md          # Detailed summary of passing test runs
├── data/in/            # Generated Parquet input dataset (10,000 rows)
├── result_<label>.json # Per-run JSON reports (timings, native/JVM ops, sorted result rows)
├── plan_<label>.txt    # Per-run final AQE and initial Spark execution plans
└── logs/               # Data-generation and per-run stdout/stderr logs
```

## How It Works

[harness.py](spark_bench/harness.py) runs **one engine per process** (all plugins, JARs, and memory settings are passed via `spark-submit`, never hardcoded in the script):

1. Runs a Parquet read + grouped aggregation query across `--warmups` + `--runs` iterations:
   ```python
   df = (spark.read.parquet(args.input).groupBy("region")
         .agg(F.count("*").alias("cnt"), F.sum("amount").alias("total")))
   rows = df.collect()
   ```
2. Extracts the `== Final Plan ==` section of `df._jdf.queryExecution().executedPlan().toString()`, strips wrapper nodes (`AdaptiveSparkPlan`, `ResultQueryStage`, `ShuffleQueryStage`, `BroadcastQueryStage`, `TableCacheQueryStage`, `AQEShuffleRead`, `InputAdapter`, `ReusedExchange`), and classifies each remaining operator with:
   ```python
   "Comet" in op or "Transformer" in op or "Velox" in op or op == "ColumnarExchange"
   ```
3. Writes `result_<label>.json` and `plan_<label>.txt`, and prints the JSON report to stdout.

### Test Setup & Dataset

- **Docker image:** `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`
- **Dataset:** 10,000 rows written to Parquet (`/work/data/in`) with `region = id % 4` and `amount = id`
- **Runner settings:** `--master local[2]`, `--warmups 1`, `--runs 5`
- **Expected output rows** (matched 100% across all 11 passing runs):
  ```json
  [
    ["0", "2500", "12495000"],
    ["1", "2500", "12497500"],
    ["2", "2500", "12500000"],
    ["3", "2500", "12502500"]
  ]
  ```

## Usage

### Run the full matrix

[run_matrix.sh](spark_bench/run_matrix.sh) expects the Spark container paths (`/opt/spark/bin/spark-submit`, `/work`, and accelerator JARs in `/jars/`):

- Comet JAR: `/jars/comet-spark-spark4.0_2.13-1.3.0.jar`
- Gluten JAR: `/jars/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar`

```bash
bash /work/run_matrix.sh
```

### Run a single engine directly

```bash
/opt/spark/bin/spark-submit \
  --master 'local[2]' \
  --conf spark.sql.ansi.enabled=true \
  /work/harness.py \
  --label vanilla_ansi_on \
  --input /work/data/in \
  --warmups 1 \
  --runs 5
```

### Engine Configurations

Configurations used in [run_matrix.sh](spark_bench/run_matrix.sh):

- **Apache DataFusion Comet**
  ```text
  --jars /jars/comet-spark-spark4.0_2.13-1.3.0.jar
  --conf spark.driver.extraClassPath=/jars/comet-spark-spark4.0_2.13-1.3.0.jar
  --conf spark.executor.extraClassPath=/jars/comet-spark-spark4.0_2.13-1.3.0.jar
  --conf spark.plugins=org.apache.spark.CometPlugin
  --conf spark.comet.enabled=true
  --conf spark.comet.exec.enabled=true
  --conf spark.comet.explainFallback.enabled=true
  --conf spark.shuffle.manager=org.apache.spark.sql.comet.execution.shuffle.CometShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
  ```
- **Apache Gluten (Velox backend)**
  ```text
  --jars /jars/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar
  --conf spark.driver.extraClassPath=/jars/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar
  --conf spark.executor.extraClassPath=/jars/gluten-velox-bundle-spark4.0_2.13-linux_amd64-1.8.0.jar
  --conf spark.plugins=org.apache.gluten.GlutenPlugin
  --conf spark.shuffle.manager=org.apache.spark.shuffle.sort.ColumnarShuffleManager
  --conf spark.memory.offHeap.enabled=true
  --conf spark.memory.offHeap.size=2g
  ```
  To keep Gluten executing natively when `spark.sql.ansi.enabled=true`, pass `--conf spark.gluten.sql.ansiFallback.enabled=false`.

### Harness CLI Arguments

| Argument | Required | Default | Description |
| :--- | :---: | ---: | :--- |
| `--label` | Yes | — | Run identifier used for output filenames and Spark app name |
| `--input` | Yes | — | Path to input Parquet dataset |
| `--warmups` | No | `1` | Number of unmeasured warmup iterations |
| `--runs` | No | `5` | Number of timed iterations (median reported) |

## Results Summary

Full details are recorded in [spark_bench/SUMMARY.md](spark_bench/SUMMARY.md).

### A. Native `linux/arm64` (Vanilla vs. DataFusion Comet 1.3.0 & 1.2.0)

| Label | Engine | ANSI | Median (s) | All runs (s) | Native ops | JVM ops | Rows match |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: | :---: |
| `vanilla_arm64_ansi_on` | Vanilla Spark 4.0.5 | `true` | 0.066 | `[0.099, 0.067, 0.066, 0.053, 0.06]` | 0 | 5 | Yes |
| `vanilla_arm64_ansi_off` | Vanilla Spark 4.0.5 | `false` | 0.063 | `[0.108, 0.064, 0.063, 0.059, 0.053]` | 0 | 5 | Yes |
| `comet_arm64_ansi_on` | Comet 1.3.0 | `true` | 0.064 | `[0.085, 0.074, 0.059, 0.064, 0.053]` | 5 | 0 | Yes |
| `comet_arm64_ansi_off` | Comet 1.3.0 | `false` | 0.050 | `[0.094, 0.051, 0.05, 0.042, 0.042]` | 5 | 0 | Yes |
| `comet12_arm64_ansi_on` | Comet 1.2.0 | `true` | 0.064 | `[0.076, 0.073, 0.059, 0.051, 0.064]` | 5 | 0 | Yes |
| `comet12_arm64_ansi_off` | Comet 1.2.0 | `false` | 0.048 | `[0.065, 0.05, 0.047, 0.047, 0.048]` | 5 | 0 | Yes |

### B. Emulated `linux/amd64` (Vanilla vs. Apache Gluten 1.8.0 Velox)

Gluten 1.8.0's official binary distribution (`apache-gluten-1.8.0-bin-spark-4.0.tar.gz`) ships `linux_amd64` native libraries only, so these runs executed under Docker Rosetta `linux/amd64` emulation alongside matching `linux/amd64` vanilla baselines. **Do not compare absolute timings directly between Table A (`arm64` native) and Table B (`amd64` emulated).**

| Label | Engine | ANSI | Median (s) | All runs (s) | Native ops | JVM ops | Rows match |
| :--- | :--- | :--- | ---: | :--- | ---: | ---: | :---: |
| `vanilla_ansi_on` | Vanilla Spark 4.0.5 | `true` | 0.237 | `[0.264, 0.237, 0.193, 0.202, 0.42]` | 0 | 5 | Yes |
| `vanilla_ansi_off` | Vanilla Spark 4.0.5 | `false` | 0.233 | `[0.33, 0.233, 0.232, 0.518, 0.224]` | 0 | 5 | Yes |
| `gluten_ansi_on` | Gluten 1.8.0 (default `ansiFallback=true`) | `true` | 0.298 | `[0.307, 0.298, 0.562, 0.255, 0.193]` | 0 | 5 | Yes |
| `gluten_ansi_off` | Gluten 1.8.0 | `false` | 0.346 | `[0.358, 0.346, 0.494, 0.212, 0.153]` | 8 | 0 | Yes |
| `gluten_ansi_on_no_fallback` | Gluten 1.8.0 (`spark.gluten.sql.ansiFallback.enabled=false`) | `true` | 0.285 | `[0.327, 0.418, 0.285, 0.213, 0.187]` | 8 | 0 | Yes |

## Key Observations

- **DataFusion Comet (1.2.0 & 1.3.0):** Kept all 5 operators native under both `ansi=true` and `ansi=false` (`CometColumnarToRow`, `CometHashAggregate`, `CometExchange`, `CometHashAggregate`, `CometNativeScan`).
- **Gluten 1.8.0 (Velox):** Fell back 100% to vanilla JVM operators under default Spark 4 ANSI mode (`ansi=true`, default `ansiFallback=true`). With `ansi=false` or `spark.gluten.sql.ansiFallback.enabled=false`, all 8 operators ran natively via Velox (`VeloxColumnarToRow`, `HashAggregateTransformer`, `InputIteratorTransformer`, `ColumnarExchange`, `VeloxResizeBatches`, `ProjectExecTransformer`, `FlushableHashAggregateTransformer`, `FileFileSourceScanExecTransformer`).
- **Correctness & operator classification:** All 11 passing runs matched the exact reference rows, and `is_native()` in [harness.py](spark_bench/harness.py) cleanly separated native and JVM operators across Comet 1.2.0/1.3.0 and Gluten 1.8.0.

## Output Format

Each run writes:

- `result_<label>.json`:
  ```json
  {
    "label": "comet_arm64_ansi_on",
    "spark": "4.0.5",
    "ansi": "true",
    "plugins": "org.apache.spark.CometPlugin",
    "median_s": 0.064,
    "all_s": [0.085, 0.074, 0.059, 0.064, 0.053],
    "native_ops": [
      "CometColumnarToRow",
      "CometHashAggregate",
      "CometExchange",
      "CometHashAggregate",
      "CometNativeScan"
    ],
    "jvm_ops": [],
    "rows": [
      ["0", "2500", "12495000"],
      ["1", "2500", "12497500"],
      ["2", "2500", "12500000"],
      ["3", "2500", "12502500"]
    ]
  }
  ```
- `plan_<label>.txt`: Full string output of `executedPlan()` (both `== Final Plan ==` and `== Initial Plan ==`).
