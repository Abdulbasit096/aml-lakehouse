"""Replay test payments to Kafka in time order, one JSON message per payment.

The label and the laundering pattern are never sent.

    python -m aml.serve.producer --source samld [--days 3] [--rate 2000]
"""
import argparse
import json
import time

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from pyspark.sql import functions as F

from aml.common.spark import get_spark, table_path
from aml.ingest.bronze import SOURCES

BROKER = "localhost:9092"
FIELDS = ["txn_id", "t", "from_account", "to_account", "amount_usd", "log_amount", "currency_paid", "currency_received",
          "payment_type", "is_cross_currency", "is_cross_border", "is_high_risk_location", "sender_location", "receiver_location"]


def test_payments(spark, source, days=None):
    """The scored test payments, optionally only those of its first days, in time order."""
    scores = spark.read.format("delta").load(table_path("gold", "scores")).where(F.col("source") == source)
    if days:
        scores = scores.where(F.col("day") < F.date_add(F.lit(scores.agg(F.min("day")).first()[0]), days))
    tx = spark.read.format("delta").load(table_path("silver", "transactions")).where(F.col("source") == source)
    return tx.join(scores.select("txn_id"), "txn_id").select(*FIELDS).orderBy("t", "txn_id")


def fresh_topic(name):
    admin = KafkaAdminClient(bootstrap_servers=BROKER, bootstrap_timeout_ms=60000)  # Kafka may still be starting
    if name in admin.list_topics():
        admin.delete_topics([name])
        while name in admin.list_topics():
            time.sleep(0.5)
        time.sleep(2)
    # One partition, because Kafka only keeps order within a partition.
    admin.create_topics([NewTopic(name=name, num_partitions=1, replication_factor=1)])
    admin.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES, required=True)
    ap.add_argument("--days", type=int)
    ap.add_argument("--rate", type=int, help="payments per second (default: as fast as possible)")
    args = ap.parse_args()
    spark = get_spark("producer")
    rows = test_payments(spark, args.source, args.days).toPandas().astype(object)
    rows = rows.where(rows.notna(), None).to_dict("records")
    spark.stop()

    topic = f"aml.{args.source}"
    fresh_topic(topic)
    producer = KafkaProducer(bootstrap_servers=BROKER, acks="all", linger_ms=20,
                             value_serializer=lambda r: json.dumps(r).encode())
    start = time.time()
    for i, r in enumerate(rows):
        producer.send(topic, r)
        if args.rate and i / args.rate > time.time() - start:
            time.sleep(i / args.rate - (time.time() - start))
    producer.flush()
    print(f"{topic}: sent {len(rows):,} payments in {time.time() - start:.1f}s")


if __name__ == "__main__":
    main()
