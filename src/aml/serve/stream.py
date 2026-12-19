"""Score payments from Kafka with Structured Streaming and compare with the batch scores.

By default it reads everything in the topic, then stops and compares. With --live it keeps
waiting for new payments until interrupted.

    python -m aml.serve.stream --source samld [--live]

ponytail: each run starts over from silver history. To resume after a crash, save the live
state together with the Kafka offsets.
"""
import argparse
import shutil
import time

import numpy as np
from kafka.admin import KafkaAdminClient
from pyspark.sql import functions as F

from aml.common.spark import ROOT, get_spark, table_path
from aml.ingest.bronze import SOURCES
from aml.serve.live import LiveFeatures
from aml.serve.model import Scorer
from aml.serve.producer import BROKER

KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8"
MESSAGE = ("txn_id long, t long, from_account string, to_account string, amount_usd double, log_amount double, "
           "currency_paid string, currency_received string, payment_type string, is_cross_currency boolean, "
           "is_cross_border boolean, is_high_risk_location boolean, sender_location string, receiver_location string")
OUTPUT = "source string, txn_id long, t long, score double, flagged boolean, model_version int, batch_id long, scored_at timestamp"
VALID = "txn_id is not null and t is not null and from_account is not null and to_account is not null and amount_usd > 0"


def seeded_state(spark, source):
    """Live state holding every payment before the test period."""
    start = spark.read.format("delta").load(table_path("gold", "scores")).where(F.col("source") == source).agg(
        F.min(F.unix_timestamp("ts"))).first()[0]
    past = (spark.read.format("delta").load(table_path("silver", "transactions")).where((F.col("source") == source) & (F.col("t") < start))
            .select("t", "from_account", "to_account", "amount_usd").orderBy("t"))
    live = LiveFeatures()
    live.seed(past.toLocalIterator(prefetchPartitions=True), start)
    return live


def compare(spark, source):
    stream = spark.read.format("delta").load(table_path("gold", "stream_scores")).where(F.col("source") == source)
    batch = spark.read.format("delta").load(table_path("gold", "scores")).where(F.col("source") == source)
    r = stream.alias("s").join(batch.alias("b"), "txn_id", "left").agg(
        F.count("*").alias("n"), F.countDistinct("txn_id").alias("ids"), F.sum(F.col("b.score").isNull().cast("int")).alias("unmatched"),
        F.max(F.abs(F.col("s.score") - F.col("b.score"))).alias("max_diff"),
        F.sum((F.abs(F.col("s.score") - F.col("b.score")) > 1e-6).cast("int")).alias("differ"),
        F.sum((F.col("s.flagged") != F.col("b.flagged")).cast("int")).alias("flag_differs")).first()
    print(f"{source}: stream against batch: {r.n:,} payments ({r.ids:,} distinct), {r.unmatched} without a batch score, "
          f"largest score difference {r.max_diff:.3g}, {r.differ:,} differ by more than 1e-6, {r.flag_differs:,} flags differ")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES, required=True)
    ap.add_argument("--live", action="store_true")
    args = ap.parse_args()
    source, out = args.source, table_path("gold", "stream_scores")
    if f"aml.{source}" not in KafkaAdminClient(bootstrap_servers=BROKER).list_topics():
        raise SystemExit(f"No topic aml.{source} in Kafka. Run make replay SOURCE={source} first.")
    spark = get_spark("stream", packages=KAFKA)
    scorer = Scorer(source)
    start = time.time()
    live = seeded_state(spark, source)
    print(f"{source}: history loaded in {time.time() - start:.1f}s", flush=True)

    (spark.createDataFrame([], OUTPUT).write.format("delta").mode("overwrite").partitionBy("source")
     .option("replaceWhere", f"source = '{source}'").save(out))
    checkpoint = ROOT / "data" / "checkpoints" / source
    shutil.rmtree(checkpoint, ignore_errors=True)
    speeds = []

    def score(batch, batch_id):
        began = time.time()
        batch = batch.persist()
        bad = batch.where(f"not coalesce({VALID}, false)")
        if n_bad := bad.count():
            bad.selectExpr(f"'{source}' source", "raw", "offset").write.format("delta").mode("append").save(table_path("silver", "stream_quarantine"))
            print(f"  batch {batch_id}: {n_bad} invalid messages quarantined", flush=True)
        rows = [r.asDict() for r in batch.where(VALID).orderBy("offset").collect()]
        batch.unpersist()
        if not rows:
            return
        scores = scorer.score(scorer.encode([live.features(r) for r in rows]))
        result = [(source, r["txn_id"], r["t"], float(s), bool(s >= scorer.threshold), scorer.version, batch_id) for r, s in zip(rows, scores)]
        (spark.createDataFrame(result, OUTPUT.rsplit(",", 1)[0]).withColumn("scored_at", F.current_timestamp())
         .coalesce(1).write.format("delta").mode("append").partitionBy("source").save(out))
        speeds.append((len(rows), time.time() - began))
        print(f"  batch {batch_id}: {len(rows):,} payments in {speeds[-1][1]:.1f}s", flush=True)

    messages = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BROKER).option("subscribe", f"aml.{source}")
                .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 20000).load()
                .select("offset", F.col("value").cast("string").alias("raw")).withColumn("p", F.from_json("raw", MESSAGE))
                .select("offset", "raw", "p.*"))
    writer = messages.writeStream.foreachBatch(score).option("checkpointLocation", str(checkpoint))
    query = (writer.trigger(processingTime="1 second") if args.live else writer.trigger(availableNow=True)).start()
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    if speeds:
        n, seconds = np.sum(speeds, axis=0)
        print(f"{source}: {n:,.0f} payments in {len(speeds)} batches, {n / seconds:,.0f} per second, "
              f"median batch {np.median([s for _, s in speeds]):.1f}s", flush=True)
        compare(spark, source)
    spark.stop()


if __name__ == "__main__":
    main()
