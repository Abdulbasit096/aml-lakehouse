"""Silver to gold: features for every transaction.

Leakage rule: a feature of a transaction at time t reads only transactions with a
timestamp strictly before t. Ties at the same timestamp are not visible to each other.

    python -m aml.features.build [--source NAME] [--until YYYY-MM-DD]   # --until writes *_sample
"""
import argparse
import time

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

from aml.common.spark import get_spark, table_path
from aml.features.snapshots import daily_snapshots
from aml.ingest.bronze import SOURCES

HOUR, DAY = 3600, 86400
WINDOWS = {"1h": HOUR, "1d": DAY, "7d": 7 * DAY}
FAN_WINDOWS = {"1d": DAY, "7d": 7 * DAY}
# Edges whose sender (or receiver) already had more than this many outgoing (incoming)
# transfers in the past day are left out of the cycle search.
HUB_CAP = 50

TRANSACTION_FEATURES = [
    "amount_usd", "log_amount", "hour", "payment_type", "currency_paid", "currency_received",
    "is_cross_currency", "is_self", "is_cross_border", "is_high_risk_location", "sender_location",
    "receiver_location", *[f"sent_{m}_{w}" for w in WINDOWS for m in ("count", "usd")],
    "secs_since_last_sent", "amount_vs_sender_mean",
]
GRAPH_FEATURES = [
    *[f"{side}_{m}_{w}" for side in ("from", "to") for w in FAN_WINDOWS
      for m in ("in_degree", "in_usd", "out_degree", "fan_in", "fan_out")],
    "cycles_2", "cycles_3", "cycles_4", "from_pagerank", "to_pagerank",
    "from_component_size", "to_component_size", "same_component",
]


def account_state(txns):
    """Per (account, time of one of its transactions): its history strictly before that time.

    A window [t-w, t) is the running total before t minus the running total before t-w,
    which stays linear for hub accounts. Distinct counterparties work the same way: a
    counterparty is counted from each payment until it expires or is renewed by the next one.
    Money is summed in whole cents so the subtraction is exact.
    """
    cents = F.round(F.col("amount_usd") * 100).cast("long")
    sent = txns.select(
        F.col("from_account").alias("account"), F.col("to_account").alias("other"), "t",
        F.lit(1).alias("sent"), cents.alias("sent_cents"),
        (~F.col("is_self")).cast("int").alias("out_edge"), F.lit(0).alias("in_edge"), F.lit(0).cast("long").alias("in_cents"))
    received = txns.where("not is_self").select(
        F.col("to_account").alias("account"), F.col("from_account").alias("other"), "t",
        F.lit(0).alias("sent"), F.lit(0).cast("long").alias("sent_cents"),
        F.lit(0).alias("out_edge"), F.lit(1).alias("in_edge"), cents.alias("in_cents"))
    ledger = sent.union(received).withColumn("real", F.lit(1))

    pair = Window.partitionBy("account", "other", "out_edge").orderBy("t")
    renewed = ledger.where("out_edge + in_edge = 1").withColumn("next_t", F.lead("t").over(pair))
    events = ledger.drop("other")
    for w, secs in FAN_WINDOWS.items():
        events = events.unionByName(renewed.select(
            "account", F.least(F.col("t") + secs, "next_t").alias("t"),
            F.col("out_edge").alias(f"out_end_{w}"), F.col("in_edge").alias(f"in_end_{w}")), allowMissingColumns=True)
    totals = [c for c in events.columns if c not in ("account", "t", "real")]
    events = events.groupBy("account", "t").agg(F.max("real").alias("real"), *[F.sum(c).alias(c) for c in totals])

    by_time = Window.partitionBy("account").orderBy("t")
    past = by_time.rangeBetween(Window.unboundedPreceding, -1)

    def before(col, w=0):
        return F.coalesce(F.sum(col).over(by_time.rangeBetween(Window.unboundedPreceding, -w - 1)), F.lit(0))

    cols = [before("sent").alias("sent_count"), (before("sent_cents") / 100).alias("sent_usd"),
            F.max(F.when(F.col("sent") > 0, F.col("t"))).over(past).alias("last_sent")]
    for w, s in WINDOWS.items():
        cols += [(before("sent") - before("sent", s)).alias(f"sent_count_{w}"),
                 ((before("sent_cents") - before("sent_cents", s)) / 100).alias(f"sent_usd_{w}")]
    for w, s in FAN_WINDOWS.items():
        cols += [(before("in_edge") - before("in_edge", s)).alias(f"in_degree_{w}"),
                 ((before("in_cents") - before("in_cents", s)) / 100).alias(f"in_usd_{w}"),
                 (before("out_edge") - before("out_edge", s)).alias(f"out_degree_{w}"),
                 (before("in_edge") - before(f"in_end_{w}")).alias(f"fan_in_{w}"),
                 (before("out_edge") - before(f"out_end_{w}")).alias(f"fan_out_{w}")]
    return events.select("account", "t", "real", *cols).where("real = 1").drop("real")


def add_account_features(txns):
    state = account_state(txns).persist(StorageLevel.DISK_ONLY)
    graph = [f"{m}_{w}" for w in FAN_WINDOWS for m in ("in_degree", "in_usd", "out_degree", "fan_in", "fan_out")]
    sent = [c for c in state.columns if c.startswith("sent_") or c == "last_sent"]
    sender = state.select(F.col("account").alias("from_account"), "t", *sent, *[F.col(c).alias(f"from_{c}") for c in graph])
    receiver = state.select(F.col("account").alias("to_account"), "t", *[F.col(c).alias(f"to_{c}") for c in graph])
    return (
        txns.join(sender, ["from_account", "t"]).join(receiver, ["to_account", "t"])
        .withColumn("hour", F.hour("ts"))
        .withColumn("secs_since_last_sent", F.col("t") - F.col("last_sent"))
        .withColumn("amount_vs_sender_mean", F.col("amount_usd") / F.expr("nullif(sent_usd / nullif(sent_count, 0), 0)"))
        .drop("sent_count", "sent_usd", "last_sent")
    ), state


def cycle_counts(txns, hub_cap=HUB_CAP):
    """Per closing payment a->b at t: time-ordered paths b->...->a inside [t - 1 day, t).

    Only the payment that closes a cycle is marked. Marking the earlier ones would use the future.
    """
    edges = txns.where("not is_self").where(
        (F.col("from_out_degree_1d") <= hub_cap) & (F.col("to_in_degree_1d") <= hub_cap)
    ).select(F.col("txn_id").alias("id"), F.col("from_account").alias("a"), F.col("to_account").alias("b"), "t",
             F.floor(F.col("t") / DAY).alias("d")).persist(StorageLevel.DISK_ONLY)
    # A window of one day spans at most two calendar days, so each first leg is copied to both.
    both_days = F.explode(F.array("d", F.col("d") + 1)).alias("d")
    first = edges.select(F.col("a").alias("x"), F.col("b").alias("m"), F.col("t").alias("t1"), both_days)
    second = edges.select(F.col("a").alias("m"), F.col("b").alias("z"), F.col("t").alias("t2"), "d", F.col("id").alias("id2"))

    two = first.join(second, (first.x == second.z) & (first.m == second.m) & (first.d == second.d)).where(
        "t1 < t2 and t2 - t1 <= 86400").groupBy(F.col("id2").alias("txn_id")).agg(F.count("*").alias("cycles_2"))

    paths = first.join(second, ["m", "d"]).where("x <> z and t1 < t2 and t2 - t1 <= 86400").select(
        "x", "m", "z", "t1", "t2", "id2").persist(StorageLevel.DISK_ONLY)
    head = paths.select("x", "z", F.col("m").alias("m1"), "t1", "t2",
                        F.explode(F.expr("array(floor(t1 / 86400), floor(t1 / 86400) + 1)")).alias("d"))
    closer = edges.select(F.col("b").alias("x"), F.col("a").alias("z"), "t", "d", "id")
    three = head.join(closer, ["x", "z", "d"]).where("t2 < t and t - t1 <= 86400").groupBy(
        F.col("id").alias("txn_id")).agg(F.count("*").alias("cycles_3"))
    tail = paths.select(F.col("z").alias("x"), F.col("x").alias("z"), F.col("m").alias("m2"), F.col("t1").alias("t3"),
                        F.col("t2").alias("t"), F.expr("floor(t2 / 86400)").alias("d"), F.col("id2").alias("id"))
    four = head.join(tail, ["x", "z", "d"]).where("t2 < t3 and t - t1 <= 86400 and m1 <> m2").groupBy(
        F.col("id").alias("txn_id")).agg(F.count("*").alias("cycles_4"))
    counts = two.join(three, "txn_id", "full").join(four, "txn_id", "full")
    return counts, (edges, paths)


def add_snapshots(txns, snapshots):
    def side(s):
        return snapshots.select("day", F.col("account").alias(f"{s}_account"), F.col("pagerank").alias(f"{s}_pagerank"),
                                F.col("component").alias(f"{s}_component"), F.col("component_size").alias(f"{s}_component_size"))

    return (
        txns.join(side("from"), ["day", "from_account"], "left").join(side("to"), ["day", "to_account"], "left")
        .withColumn("same_component", F.coalesce(F.col("from_component") == F.col("to_component"), F.lit(False)))
        .drop("from_component", "to_component")
        .fillna(0, ["from_pagerank", "to_pagerank", "from_component_size", "to_component_size"])
    )


def build_features(spark, txns, hub_cap=HUB_CAP, timed=False):
    """All features, through one entry point so that one test covers them all."""
    start = time.time()

    def step(name, df):
        nonlocal start
        if timed:
            n = df.count()
            print(f"  {name}: {n:,} rows, {time.time() - start:.1f}s", flush=True)
            start = time.time()

    txns = txns.persist(StorageLevel.DISK_ONLY)
    snapshots = daily_snapshots(spark, txns).persist(StorageLevel.DISK_ONLY)
    step("snapshots", snapshots)
    df, state = add_account_features(txns)
    df = df.persist(StorageLevel.DISK_ONLY)
    step("window features", df)
    cycles, held = cycle_counts(df, hub_cap)
    cycles = cycles.persist(StorageLevel.DISK_ONLY)
    step("cycles", cycles)
    if timed:
        print(f"  edges in cycle search {held[0].count():,}, two-hop paths {held[1].count():,}", flush=True)
        start = time.time()
    out = add_snapshots(df.join(cycles, "txn_id", "left").fillna(0, ["cycles_2", "cycles_3", "cycles_4"]), snapshots)
    return out.select("source", "txn_id", "ts", "t", "day", "from_account", "to_account", "label", "pattern",
                      *TRANSACTION_FEATURES, *GRAPH_FEATURES)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES)
    ap.add_argument("--until", help="only days before this date")
    args = ap.parse_args()
    spark = get_spark("features")
    for source in [args.source] if args.source else SOURCES:
        start = time.time()
        print(source, flush=True)
        txns = spark.read.format("delta").load(table_path("silver", "transactions")).where(F.col("source") == source)
        if args.until:
            txns = txns.where(F.col("day") < args.until)
        out = table_path("gold", "features" + ("_sample" if args.until else ""))
        (build_features(spark, txns, timed=True).repartition("day").write.format("delta").mode("overwrite")
         .partitionBy("source", "day").option("replaceWhere", f"source = '{source}'").save(out))
        n, expected = spark.read.format("delta").load(out).where(F.col("source") == source).count(), txns.count()
        if n != expected:
            raise ValueError(f"{source}: {n} feature rows for {expected} transactions")
        print(f"  total: {n:,} rows, {time.time() - start:.1f}s -> {out}", flush=True)
        spark.catalog.clearCache()
    spark.stop()


if __name__ == "__main__":
    main()
