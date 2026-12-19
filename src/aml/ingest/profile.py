"""Profile the bronze tables: rows, date range, labels, nulls, duplicates, daily counts.

    python -m aml.ingest.profile [--sample]
"""
import argparse
import time

from pyspark.sql import functions as F

from aml.common.spark import get_spark, table_path
from aml.ingest.bronze import SOURCES

TS = {
    "amlworld_hi_small": "to_timestamp(timestamp, 'yyyy/MM/dd HH:mm')",
    "samld": "to_timestamp(concat_ws(' ', date, time), 'yyyy-MM-dd HH:mm:ss')",
}
AMOUNTS = {"amlworld_hi_small": ["amount_received", "amount_paid"], "samld": ["amount"]}
ACCOUNTS = {
    "amlworld_hi_small": ("concat_ws('_', from_bank, from_account)", "concat_ws('_', to_bank, to_account)"),
    "samld": ("sender_account", "receiver_account"),
}


def profile(spark, name, suffix=""):
    cols = SOURCES[name][2]
    df = spark.read.format("delta").load(table_path("bronze", name + suffix)).select(*cols)
    df = df.withColumn("_ts", F.expr(TS[name])).withColumn("_y", F.col("is_laundering").cast("int"))
    s = df.agg(
        F.count("*").alias("rows"), F.sum("_y").alias("illicit"),
        F.min("_ts").alias("first"), F.max("_ts").alias("last"),
        F.sum(F.col("_ts").isNull().cast("int")).alias("bad_timestamps"),
        F.sum((~F.col("is_laundering").isin("0", "1") | F.col("is_laundering").isNull()).cast("int")).alias("bad_labels"),
        *[F.sum((F.col(a).cast("decimal(24,6)").isNull() | (F.col(a).cast("decimal(24,6)") <= 0)).cast("int")).alias(f"bad_{a}") for a in AMOUNTS[name]],
        *[F.sum(F.col(c).isNull().cast("int")).alias(f"null_{c}") for c in cols],
    ).first().asDict()
    nulls = {k[5:]: v for k, v in s.items() if k.startswith("null_")}
    print(f"\n=== {name}{suffix}")
    for k, v in s.items():
        if not k.startswith("null_"):
            print(f"{k}: {v:,}" if isinstance(v, int) else f"{k}: {v}")
    print(f"label rate: {s['illicit'] / s['rows']:.5%}")
    print("null rates:", {k: f"{v / s['rows']:.4%}" for k, v in nulls.items() if v} or "no nulls in any column")
    print(f"extra copies of exact duplicates: {s['rows'] - df.select(*cols).distinct().count():,}")
    src, dst = ACCOUNTS[name]
    print(f"accounts: {df.select(F.expr(src)).union(df.select(F.expr(dst))).distinct().count():,}")
    daily = df.groupBy(F.to_date("_ts").alias("day")).agg(F.count("*").alias("n"), F.sum("_y").alias("bad")).orderBy("day").collect()
    print(f"active days: {len(daily)}, mean illicit per day: {s['illicit'] / len(daily):.1f}")
    if len(daily) <= 31:
        for r in daily:
            print(f"  {r.day} {r.n:>10,} illicit {r.bad:>5,} ({r.bad / r.n:.3%})")
    q = df.select(F.percentile_approx(F.unix_timestamp("_ts"), [0.6, 0.8], 100000).alias("q")).first().q
    for label, v in zip(("60%", "80%"), q):
        print(f"{label} timestamp quantile: {time.strftime('%Y-%m-%d %H:%M', time.gmtime(v))}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true")
    suffix = "_sample" if ap.parse_args().sample else ""
    spark = get_spark("profile")
    for name in SOURCES:
        start = time.time()
        profile(spark, name, suffix)
        print(f"profiled in {time.time() - start:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
