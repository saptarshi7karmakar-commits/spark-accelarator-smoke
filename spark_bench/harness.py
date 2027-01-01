"""One engine per process. Set plugins, JARs and memory on spark-submit, never in this script."""
import argparse, json, re, statistics, time
from pyspark.sql import SparkSession, functions as F

WRAPPERS = {"AdaptiveSparkPlan", "ResultQueryStage", "ShuffleQueryStage", "BroadcastQueryStage",
            "TableCacheQueryStage", "AQEShuffleRead", "InputAdapter", "ReusedExchange"}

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

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--label", required=True)
    p.add_argument("--input", required=True)
    p.add_argument("--warmups", type=int, default=1)
    p.add_argument("--runs", type=int, default=5)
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
    report = {
        "label": args.label,
        "spark": spark.version,
        "ansi": spark.conf.get("spark.sql.ansi.enabled"),
        "plugins": spark.conf.get("spark.plugins", ""),
        "median_s": round(statistics.median(times), 3),
        "all_s": [round(t, 3) for t in times],
        "native_ops": [o for o in ops if is_native(o)],
        "jvm_ops": [o for o in ops if not is_native(o)],
        "rows": sorted([str(v) for v in r] for r in rows),  # diff across engines
    }
    with open(f"result_{args.label}.json", "w") as f:
        json.dump(report, f, indent=2)
    with open(f"plan_{args.label}.txt", "w") as f:
        f.write(plan)
    print(json.dumps(report, indent=2))
    spark.stop()

if __name__ == "__main__":
    main()
