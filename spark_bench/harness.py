"""One engine per process. Set plugins, JARs and memory on spark-submit, never in this script."""
import argparse, json, re, statistics, time
from pyspark.sql import SparkSession, functions as F

WRAPPERS = {"AdaptiveSparkPlan", "ResultQueryStage", "ShuffleQueryStage", "BroadcastQueryStage",
            "TableCacheQueryStage", "AQEShuffleRead", "InputAdapter", "ReusedExchange"}

LONG_MAX = 9223372036854775807

def operators(plan: str) -> list:
    final = plan.split("== Initial Plan ==")[0]
    names = []
    for line in final.splitlines():
        m = re.match(r"^[\s:+\-]*(?:\*\(\d+\)\s*|\^\(\d+\)\s*|\^\s*)?([A-Za-z]\w*)", line)
        if m and m.group(1) not in WRAPPERS:
            names.append(m.group(1))
    return names

def is_native(op: str) -> bool:
    # Naming heuristic for Comet and Gluten operators; check it against your versions.
    return "Comet" in op or "Transformer" in op or "Velox" in op or op == "ColumnarExchange"

def _extract_error_class(exc: Exception, msg: str):
    for getter in ("getCondition", "getErrorClass"):
        fn = getattr(exc, getter, None)
        if callable(fn):
            cond = fn()
            if cond:
                return cond
    m = re.search(r"\[([A-Z0-9_]+)\]", msg)
    return m.group(1) if m else None

def _build_dim(spark: SparkSession, base, dim_input: str = None):
    if dim_input:
        return spark.read.parquet(dim_input)
    # Fallback when --dim-input is not passed so harness.py stays standalone.
    return (
        base.select("region")
        .distinct()
        .withColumn("divisor", F.when(F.col("region") == 0, F.lit(0))
                    .when(F.col("region") == 1, F.lit(2))
                    .when(F.col("region") == 2, F.lit(4))
                    .otherwise(F.lit(5)))
        .withColumn("code", F.when(F.col("region") == 0, F.lit("0x"))
                    .when(F.col("region") == 1, F.lit("10"))
                    .when(F.col("region") == 2, F.lit("20"))
                    .otherwise(F.lit("30")))
        .withColumn("offset_val", F.when(F.col("region") == 0, F.lit(LONG_MAX))
                    .when(F.col("region") == 1, F.lit(100))
                    .when(F.col("region") == 2, F.lit(200))
                    .otherwise(F.lit(300)))
    )

def run_ansi_checks(spark: SparkSession, input_path: str, ansi_enabled: bool,
                    dim_input: str = None) -> dict:
    """Test ANSI runtime error semantics using non-equality predicates and joins/aggregations."""
    base = spark.read.parquet(input_path)
    dim = _build_dim(spark, base, dim_input)
    joined = base.filter(F.col("amount") > 0).join(dim.hint("merge"), on="region", how="inner")
    cases = [
        (
            "overflow",
            base.filter(F.col("amount") > 0)
            .select((F.col("amount").cast("bigint") + F.lit(LONG_MAX)).alias("v"))
            .agg(F.min("v").alias("v")),
            "ARITHMETIC_OVERFLOW",
            "-9223372036854775808",
            "scalar",
        ),
        (
            "divide_by_zero",
            base.filter((F.col("region") < 1) & (F.col("amount") > 0))
            .select((F.col("amount").cast("double") / F.col("region").cast("double")).alias("v"))
            .agg(F.max("v").alias("v")),
            "DIVIDE_BY_ZERO",
            None,
            "scalar",
        ),
        (
            "invalid_cast",
            base.filter(F.col("amount") > 0)
            .select(F.concat(F.col("amount").cast("string"), F.lit("x")).cast("int").alias("v"))
            .agg(F.max("v").alias("v")),
            "CAST_INVALID_INPUT",
            None,
            "scalar",
        ),
        # Additional cases introducing sort-merge joins and grouped aggregations
        (
            "overflow_join_agg",
            joined.select(
                F.col("region"),
                (F.col("amount").cast("bigint") + F.col("offset_val").cast("bigint")).alias("v"),
            )
            .groupBy("region")
            .agg(F.min("v").alias("min_v"))
            .orderBy("region"),
            "ARITHMETIC_OVERFLOW",
            [
                ["0", "-9223372036854775805"],
                ["1", "101"],
                ["2", "202"],
                ["3", "303"],
            ],
            "rows",
        ),
        (
            "divide_by_zero_join_agg",
            joined.select(
                F.col("region"),
                (F.col("amount").cast("double") / F.col("divisor").cast("double")).alias("v"),
            )
            .groupBy("region")
            .agg(F.count("v").alias("non_null_cnt"), F.max("v").alias("max_v"))
            .orderBy("region"),
            "DIVIDE_BY_ZERO",
            [
                ["0", "0", "None"],
                ["1", "2500", "4998.5"],
                ["2", "2500", "2499.5"],
                ["3", "2500", "1999.8"],
            ],
            "rows",
        ),
        (
            "invalid_cast_join_agg",
            joined.select(
                F.col("region"),
                F.concat(F.col("code"), (F.col("amount") % 10).cast("string")).cast("int").alias("v"),
            )
            .groupBy("region")
            .agg(F.count("v").alias("non_null_cnt"), F.max("v").alias("max_v"))
            .orderBy("region"),
            "CAST_INVALID_INPUT",
            [
                ["0", "0", "None"],
                ["1", "2500", "109"],
                ["2", "2500", "208"],
                ["3", "2500", "309"],
            ],
            "rows",
        ),
    ]
    results = {}
    for name, df, expected_error, expected_value, mode in cases:
        plan = ""
        try:
            rows = df.collect()
            if mode == "rows":
                value = sorted([str(v) for v in r] for r in rows)
                matched = value == expected_value
            else:
                value = None if rows[0][0] is None else str(rows[0][0])
                matched = value == expected_value
            entry = {
                "status": "ok",
                "value": value,
                "error_class": None,
                "error_message": None,
                "expected": f"error:{expected_error}" if ansi_enabled else f"value:{expected_value}",
                "passed": (not ansi_enabled) and matched,
            }
        except Exception as exc:
            msg = str(exc)
            error_class = _extract_error_class(exc, msg)
            entry = {
                "status": "error",
                "value": None,
                "error_class": error_class,
                "error_message": msg.splitlines()[0][:240] if msg else type(exc).__name__,
                "expected": f"error:{expected_error}" if ansi_enabled else f"value:{expected_value}",
                "passed": ansi_enabled and (
                    error_class == expected_error or expected_error in msg.upper()
                ),
            }
        finally:
            try:
                plan = df._jdf.queryExecution().executedPlan().toString()
            except Exception:
                plan = ""
        ops = operators(plan) if plan else []
        entry["native_ops"] = [o for o in ops if is_native(o)]
        entry["jvm_ops"] = [o for o in ops if not is_native(o)]
        results[name] = entry
    return results

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--label", required=True)
    p.add_argument("--input", required=True)
    p.add_argument("--dim-input", default=None,
                   help="Optional dimension Parquet dataset for join+agg ANSI checks")
    p.add_argument("--warmups", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--ansi-checks", action="store_true",
                   help="Also test ANSI overflow, divide-by-zero, and invalid cast semantics")
    args = p.parse_args()
    spark = SparkSession.builder.appName(f"bench-{args.label}").getOrCreate()
    times = []
    for i in range(args.warmups + args.runs):
        df = (spark.read.parquet(args.input).groupBy("region")
              .agg(F.count("*").alias("cnt"), F.sum("amount").alias("total")))
        t0 = time.perf_counter()
        rows = df.collect()                      # small result: one row per region
        elapsed = time.perf_counter() - t0
        if i >= args.warmups:
            times.append(elapsed)
    plan = df._jdf.queryExecution().executedPlan().toString()  # final AQE plan
    ops = operators(plan)
    ansi_val = spark.conf.get("spark.sql.ansi.enabled")
    report = {
        "label": args.label,
        "spark": spark.version,
        "ansi": ansi_val,
        "plugins": spark.conf.get("spark.plugins", ""),
        "median_s": round(statistics.median(times), 3),
        "all_s": [round(t, 3) for t in times],
        "native_ops": [o for o in ops if is_native(o)],
        "jvm_ops": [o for o in ops if not is_native(o)],
        "rows": sorted([str(v) for v in r] for r in rows),  # diff across engines
    }
    if args.ansi_checks:
        report["ansi_checks"] = run_ansi_checks(
            spark, args.input, ansi_val.lower() == "true", args.dim_input
        )
    with open(f"result_{args.label}.json", "w") as f:
        json.dump(report, f, indent=2)
    with open(f"plan_{args.label}.txt", "w") as f:
        f.write(plan)
    print(json.dumps(report, indent=2))
    spark.stop()

if __name__ == "__main__":
    main()
