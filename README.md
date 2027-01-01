# Spark Accelerator Smoke Tests (Spark 4.0.5)

Smoke-test suite checking native execution, operator fallbacks, output correctness, and Spark 4 ANSI runtime error semantics (`overflow`, `divide_by_zero`, `invalid_cast` — scalar and sort-merge join+aggregation) across **Vanilla Spark 4.0.5**, **Apache DataFusion Comet** (`1.2.0` & `1.3.0`), and **Apache Gluten** (`1.8.0`, Velox backend).

> **Smoke test, not a benchmark:** On 10,000 rows, scheduling and initialization dominate elapsed time. Timings cannot be used to rank engines.

## Repository Layout

```text
Dockerfile              # Spark 4.0.5 image with Comet 1.2/1.3 & Gluten 1.8 (amd64) JARs
spark_bench/
├── harness.py          # Single-engine runner (timings, plan parsing, row & ANSI checks)
├── run_matrix.sh       # Generates Parquet datasets and runs arm64/amd64 suites
├── DETAILS.md          # Full reference: checks, env vars, engine configs, output schema
└── SUMMARY.md          # Recorded 11-run results matrix and observations
```

## Quick Start (Docker)

[Dockerfile](Dockerfile) bundles `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu` with Comet `1.3.0` / `1.2.0` JARs and (on `amd64`, or with `--build-arg INCLUDE_GLUTEN=true`) the Gluten `1.8.0` Velox bundle.

```bash
# arm64 (Vanilla Spark 4.0.5 + Comet 1.3.0 + Comet 1.2.0)
docker build -t spark-accel-smoke:arm64 .
docker run --rm -v "$(pwd)/spark_bench:/work" spark-accel-smoke:arm64 --suite arm64

# amd64 (Vanilla Spark 4.0.5 + Gluten 1.8.0 Velox + Comet JARs)
docker build --platform linux/amd64 -t spark-accel-smoke:amd64 .
docker run --rm --platform linux/amd64 -v "$(pwd)/spark_bench:/work" spark-accel-smoke:amd64 --suite amd64
```

## Key Findings

- **Baseline aggregation:** All 11 runs matched the reference rows.
- **Comet 1.2.0 & 1.3.0 (`arm64`):** Kept **100% of operators native** (`Comet*`) across baseline, scalar, and join+agg queries. Under `ansi=true`, `overflow` and `invalid_cast` pass cleanly, while **`divide_by_zero`** and **`divide_by_zero_join_agg`** throw `SparkArithmeticException: [DIVIDE_BY_ZERO]` in the JVM but surface `'NoneType' object has no attribute 'contextType'` in PySpark ([result_comet_arm64_ansi_on.json](spark_bench/result_comet_arm64_ansi_on.json)).
- **Gluten 1.8.0 Velox (`amd64`):** Falls back 100% to JVM under default `ansi=true` (`ansiFallback=true`, **6/6 pass**), runs 100% native with `ansi=false` (**6/6 pass**), and under `ansiFallback.enabled=false` aborts with `VeloxUserError` without mapping to Spark 4 structured error classes (**0/6** error-class match).

## Documentation

- **[spark_bench/SUMMARY.md](spark_bench/SUMMARY.md)** — Full 11-run results table, ANSI check pass/fail matrix, and observations.
- **[spark_bench/DETAILS.md](spark_bench/DETAILS.md)** — Check definitions, environment variables, single-engine commands, Spark configs, CLI flags, and JSON output schema.
