# Spark Harness Test Results (Spark 4.0.5)

Smoke-test results from running [harness.py](harness.py) across Vanilla Spark, Apache DataFusion Comet, and Apache Gluten (Velox) inside Docker (`apache/spark:4.0.5-scala2.13-java17-python3-ubuntu`).

- **Dataset:** 10,000 rows (`region = id % 4`, `amount = id`) in Parquet (`/work/data/in`)
- **Settings:** `--master local[2]`, `--warmups 1`, `--runs 5`
- **Reference rows (matched 100% across all 11 passing runs):**
  `[['0', '2500', '12495000'], ['1', '2500', '12497500'], ['2', '2500', '12500000'], ['3', '2500', '12502500']]`

## Summary Table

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

### Failed Attempts (`linux/amd64` Rosetta Emulation)

- Both **Comet 1.3.0** and **Comet 1.2.0** crashed with `exit=134` (`SIGSEGV` in `libcomet.so` inside `Native.createPlan` / `drop_glue<IntoIter<String>>`) under `linux/amd64` Rosetta emulation (even with `CometShuffleManager` disabled and `local[1]`). Crash reports were moved to `logs/hs_err_pid*.log`.
- Running Comet natively on `linux/arm64` (Table A) succeeded with 0 crashes and 5/5 native operators.

## Key Observations

1. **ANSI fallback validated empirically:**
   - **DataFusion Comet (1.2.0 & 1.3.0):** Kept all 5 operators native under both `ansi=true` and `ansi=false` (`CometColumnarToRow`, `CometHashAggregate`, `CometExchange`, `CometHashAggregate`, `CometNativeScan`).
   - **Gluten 1.8.0 (Velox):** Fell back 100% to vanilla JVM operators under default Spark 4 ANSI mode (`ansi=true`, default `ansiFallback=true`). With `ansi=false` or `spark.gluten.sql.ansiFallback.enabled=false`, all 8 operators ran natively via Velox (`VeloxColumnarToRow`, `HashAggregateTransformer`, `InputIteratorTransformer`, `ColumnarExchange`, `VeloxResizeBatches`, `ProjectExecTransformer`, `FlushableHashAggregateTransformer`, `FileFileSourceScanExecTransformer`).
2. **Smoke test, not a benchmark:** On only 10,000 rows, JVM/native scheduling and shuffle setup overhead dominate elapsed time (so native Gluten can look slower than vanilla here).
3. **Operator heuristic check:** `harness.py`'s `is_native()` accurately separated every native and JVM operator in both Comet 1.2.0/1.3.0 and Gluten 1.8.0.
