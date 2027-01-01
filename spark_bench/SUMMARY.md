# Spark Accelerator Smoke-Test Summary (Spark 4.0.5)

Smoke-test results from running [harness.py](harness.py) via [run_matrix.sh](run_matrix.sh) across Vanilla Spark 4.0.5, Apache DataFusion Comet (1.2.0 and 1.3.0), and Apache Gluten (1.8.0, Velox backend) using the `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu` Docker image (now packaged with all JARs and dependencies in [../Dockerfile](../Dockerfile)).

Reproducible via:

```bash
# arm64 (Vanilla + Comet 1.3.0 + Comet 1.2.0)
docker build -t spark-accel-smoke:arm64 .
docker run --rm -v "$(pwd)/spark_bench:/work" spark-accel-smoke:arm64 --suite arm64

# amd64 (Vanilla + Gluten 1.8.0 Velox + Comet JARs)
docker build --platform linux/amd64 -t spark-accel-smoke:amd64 .
docker run --rm --platform linux/amd64 -v "$(pwd)/spark_bench:/work" spark-accel-smoke:amd64 --suite amd64
```

- **Datasets:**
  - `data/in`: 10,000 rows (`region = id % 4`, `amount = id`) in Parquet
  - `data/dim`: 4 rows (`region`, `divisor`, `code`, `offset_val`) in Parquet for the join+aggregation ANSI checks
- **Settings:** 1 warmup, 5 measured iterations (default settings in `harness.py`)
- **Reference rows source:** Taken from the Vanilla Spark 4.0.5 baseline run `vanilla_arm64_ansi_on` for the `linux/arm64` suite and verified identical against `vanilla_ansi_on` for the `linux/amd64` suite:
  `[['0', '2500', '12495000'], ['1', '2500', '12497500'], ['2', '2500', '12500000'], ['3', '2500', '12502500']]`

> **Timing disclaimer:** This is a smoke test, not a performance benchmark. On 10,000 rows, scheduling, JVM/native initialization, and shuffle setup overhead dominate elapsed time. **The recorded timings do not support ranking the engines.**

## Baseline Aggregation Summary Table

Results are grouped by architecture and **must not be compared directly across tables**.

### A. `linux/arm64` Suite (Vanilla vs. DataFusion Comet 1.3.0 & 1.2.0)

Reproducible via `bash spark_bench/run_matrix.sh --suite arm64`.

| Label | Engine | ANSI | Median (s) | Native ops | JVM ops | Matches reference |
| :--- | :--- | :--- | ---: | ---: | ---: | :---: |
| `vanilla_arm64_ansi_on` | Vanilla Spark 4.0.5 (reference) | `true` | 0.069 | 0 | 5 | Ref |
| `vanilla_arm64_ansi_off` | Vanilla Spark 4.0.5 | `false` | 0.079 | 0 | 5 | Yes |
| `comet_arm64_ansi_on` | Comet 1.3.0 | `true` | 0.053 | 5 | 0 | Yes |
| `comet_arm64_ansi_off` | Comet 1.3.0 | `false` | 0.049 | 5 | 0 | Yes |
| `comet12_arm64_ansi_on` | Comet 1.2.0 | `true` | 0.052 | 5 | 0 | Yes |
| `comet12_arm64_ansi_off` | Comet 1.2.0 | `false` | 0.049 | 5 | 0 | Yes |

### B. `linux/amd64` Suite (Vanilla vs. Apache Gluten 1.8.0 Velox)

Gluten 1.8.0's official binary distribution (`apache-gluten-1.8.0-bin-spark-4.0.tar.gz`) ships `linux_amd64` native libraries only, so it is evaluated against matching `linux/amd64` Vanilla Spark baselines. Reproducible via `bash spark_bench/run_matrix.sh --suite amd64`.

| Label | Engine | ANSI | Median (s) | Native ops | JVM ops | Matches reference |
| :--- | :--- | :--- | ---: | ---: | ---: | :---: |
| `vanilla_ansi_on` | Vanilla Spark 4.0.5 (reference) | `true` | 0.290 | 0 | 5 | Ref |
| `vanilla_ansi_off` | Vanilla Spark 4.0.5 | `false` | 0.270 | 0 | 5 | Yes |
| `gluten_ansi_on` | Gluten 1.8.0 (default `ansiFallback=true`) | `true` | 0.331 | 0 | 5 | Yes |
| `gluten_ansi_off` | Gluten 1.8.0 | `false` | 0.266 | 8 | 0 | Yes |
| `gluten_ansi_on_no_fallback` | Gluten 1.8.0 (`spark.gluten.sql.ansiFallback.enabled=false`) | `true` | 0.258 | 8 | 0 | Yes |

## ANSI Error-Behavior Verification (Scalar + Join/Aggregation)

Matching aggregation rows alone does **not** prove that Spark 4's ANSI runtime error semantics are preserved. [harness.py](harness.py) runs six ANSI checks using non-equality predicates and `merge`-hinted joins over Parquet columns so Catalyst cannot constant-fold the expressions on the driver:

| Case | Description | Expected (`ansi=true`) | Expected (`ansi=false`) |
| :--- | :--- | :--- | :--- |
| `overflow` | `min(amount + 9223372036854775807)` where `amount > 0` | Error: `ARITHMETIC_OVERFLOW` | Value: `"-9223372036854775808"` |
| `divide_by_zero` | `max(cast(amount as double) / cast(region as double))` where `region < 1 AND amount > 0` | Error: `DIVIDE_BY_ZERO` | Value: `null` |
| `invalid_cast` | `max(cast(concat(cast(amount as string), 'x') as int))` where `amount > 0` | Error: `CAST_INVALID_INPUT` | Value: `null` |
| `overflow_join_agg` | Sort-merge join `base` (`amount > 0`) with `dim` on `region`, `groupBy(region).agg(min(amount + offset_val))` | Error: `ARITHMETIC_OVERFLOW` | Rows: `[['0', '-9223372036854775805'], ['1', '101'], ['2', '202'], ['3', '303']]` |
| `divide_by_zero_join_agg` | Sort-merge join `base` (`amount > 0`) with `dim` on `region`, `groupBy(region).agg(count(v), max(v))` for `v = double(amount) / double(divisor)` | Error: `DIVIDE_BY_ZERO` | Rows: `[['0', '0', 'None'], ['1', '2500', '4998.5'], ['2', '2500', '2499.5'], ['3', '2500', '1999.8']]` |
| `invalid_cast_join_agg` | Sort-merge join `base` (`amount > 0`) with `dim` on `region`, `groupBy(region).agg(count(v), max(v))` for `v = int(concat(code, string(amount % 10)))` | Error: `CAST_INVALID_INPUT` | Rows: `[['0', '0', 'None'], ['1', '2500', '109'], ['2', '2500', '208'], ['3', '2500', '309']]` |

### Results Matrix (`native_ops` / `jvm_ops`, Pass/Fail)

| Label | `overflow` | `divide_by_zero` | `invalid_cast` | `overflow_join_agg` | `divide_by_zero_join_agg` | `invalid_cast_join_agg` |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| `vanilla_arm64_ansi_on` | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/16`) | PASS (`0/16`) | PASS (`0/16`) |
| `vanilla_arm64_ansi_off` | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/16`) | PASS (`0/16`) | PASS (`0/16`) |
| `comet_arm64_ansi_on` | PASS (`6/0`) | FAIL* (`6/0`) | PASS (`6/0`) | PASS (`14/0`) | FAIL* (`14/0`) | PASS (`14/0`) |
| `comet_arm64_ansi_off` | PASS (`7/0`) | PASS (`7/0`) | PASS (`7/0`) | PASS (`15/0`) | PASS (`15/0`) | PASS (`15/0`) |
| `comet12_arm64_ansi_on` | PASS (`6/0`) | FAIL* (`6/0`) | PASS (`6/0`) | PASS (`14/0`) | FAIL* (`14/0`) | PASS (`14/0`) |
| `comet12_arm64_ansi_off` | PASS (`7/0`) | PASS (`7/0`) | PASS (`7/0`) | PASS (`15/0`) | PASS (`15/0`) | PASS (`15/0`) |
| `vanilla_ansi_on` | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/16`) | PASS (`0/16`) | PASS (`0/16`) |
| `vanilla_ansi_off` | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/16`) | PASS (`0/16`) | PASS (`0/16`) |
| `gluten_ansi_on` | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/7`) | PASS (`0/15`) | PASS (`0/15`) | PASS (`0/15`) |
| `gluten_ansi_off` | PASS (`9/0`) | PASS (`9/0`) | PASS (`9/0`) | PASS (`20/0`) | PASS (`20/0`) | PASS (`20/0`) |
| `gluten_ansi_on_no_fallback` | FAIL** (`6/1`) | FAIL** (`6/1`) | FAIL** (`6/1`) | FAIL** (`17/1`) | FAIL** (`17/1`) | FAIL** (`17/1`) |

- **`*` Comet `divide_by_zero` / `divide_by_zero_join_agg` (`ansi=true`):** Both Comet 1.2.0 and 1.3.0 throw the expected `org.apache.spark.SparkArithmeticException: [DIVIDE_BY_ZERO]` inside the JVM via `ShimSparkErrorConverter.convertErrorType(ShimSparkErrorConverter.scala:90)`, but with a null query context. When PySpark handles the error, it fails with `'NoneType' object has no attribute 'contextType'`, masking the `DIVIDE_BY_ZERO` error class on the Python side.
- **`**` Gluten `ansi=true` with `spark.gluten.sql.ansiFallback.enabled=false`:** Velox *does* fail every query at runtime with `org.apache.gluten.exception.GlutenException` wrapping `VeloxUserError` (`Arithmetic overflow: ...`, `(0 vs. 0) division by zero`, `Cannot cast VARCHAR '...' to INTEGER`), so it does not silently return wrong answers — however, it does not map these errors to Spark 4's structured error classes (`ARITHMETIC_OVERFLOW`, `DIVIDE_BY_ZERO`, `CAST_INVALID_INPUT`).

## Key Observations

1. **ANSI fallback behavior:**
   - **DataFusion Comet (1.2.0 & 1.3.0):** Kept **100% of operators native** on both the baseline aggregation (`5/0`) and all six ANSI checks (scalar `6-7/0`, join+agg `14-15/0`, using `CometSortMergeJoin`, `CometExchange`, `CometHashAggregate`, `CometSort`).
   - **Gluten 1.8.0 (Velox):** Fell back 100% to vanilla JVM operators under default Spark 4 ANSI mode (`ansi=true`, default `ansiFallback=true`), preserving exact Spark 4 error classes (`6/6` pass). With `ansi=false`, all operators ran natively (`8/0` baseline, `9/0` scalar, `20/0` join+agg using `ShuffledHashJoinExecTransformer`) and passed `6/6`.
2. **Error-class fidelity under forced native ANSI execution:**
   - Comet preserves `ARITHMETIC_OVERFLOW` and `CAST_INVALID_INPUT` end-to-end in PySpark, while `DIVIDE_BY_ZERO` triggers a PySpark `contextType` error-formatting failure due to a null query context in `ShimSparkErrorConverter`.
   - Gluten with `ansiFallback.enabled=false` raises `VeloxUserError` instead of Spark 4 structured error classes, and leaves the final stage `HashAggregate` (scalar) or `Sort` (join+agg) as a JVM operator on the aborted plan.
3. **Operator classification:** `harness.py`'s `is_native()` accurately separated every native and JVM operator across Comet 1.2.0/1.3.0 and Gluten 1.8.0.
