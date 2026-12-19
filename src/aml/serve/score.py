"""Score the test period in batch. Writes gold/scores, gold/alerts and gold/alert_factors.

Each day's 100 highest scores become alerts, and only alerts are explained.

    python -m aml.serve.score [--source NAME]
"""
import argparse
import time

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from aml.common.spark import get_spark, table_path
from aml.ingest.bronze import SOURCES
from aml.models.data import DAY, load, splits
from aml.serve.model import Scorer, register

ALERTS_PER_DAY = 100
FACTORS = 5


def top_per_day(score, day, k):
    """Row positions of the k highest scores of each day, and their rank from 1."""
    order = np.lexsort((-score, day))
    starts = np.flatnonzero(np.r_[True, day[order][1:] != day[order][:-1]])
    rank = np.arange(len(order)) - np.repeat(starts, np.diff(np.r_[starts, len(order)])) + 1
    return order[rank <= k], rank[rank <= k]


def factors(scorer, X, ids):
    """The features that raised each alert's score the most, largest first."""
    contrib, rows = scorer.explain(X), []
    for i, txn_id in enumerate(ids):
        for place, j in enumerate(np.argsort(-contrib[i])[:FACTORS], 1):
            name, v = scorer.names[j], X[i, j]
            text = "missing" if np.isnan(v) else scorer.categories[name][int(v)] if name in scorer.categories else f"{v:,.6g}"
            rows.append((int(txn_id), place, name, text, float(contrib[i, j])))
    return pd.DataFrame(rows, columns=["txn_id", "place", "feature", "value", "contribution"])


def save(df, table, source):
    (df.write.format("delta").mode("overwrite").option("replaceWhere", f"source = '{source}'")
     .partitionBy("source").save(table_path("gold", table)))


def run(source):
    start = time.time()
    data = load(source)
    register(source, data.categories)
    scorer = Scorer(source)
    test = splits(source, data.t)["test"]
    X = data.X[np.ix_(test, [data.names.index(n) for n in scorer.names])]
    ids, day = data.ids[test], data.t[test] // DAY
    del data
    score = scorer.score(X)
    picked, rank = top_per_day(score, day, ALERTS_PER_DAY)
    why = factors(scorer, X[picked], ids[picked])

    spark = get_spark("score")
    tx = spark.read.format("delta").load(table_path("silver", "transactions")).where(F.col("source") == source)
    scores = spark.createDataFrame(pd.DataFrame({"txn_id": ids, "score": score.astype(float), "flagged": score >= scorer.threshold}))
    scores = tx.select("source", "txn_id", "ts", "day").join(scores, "txn_id").withColumn("model_version", F.lit(scorer.version))
    save(scores, "scores", source)
    ranks = spark.createDataFrame(pd.DataFrame({"txn_id": ids[picked], "day_rank": rank.astype(int)}))
    saved = spark.read.format("delta").load(table_path("gold", "scores")).where(F.col("source") == source)
    alerts = saved.join(ranks, "txn_id").join(tx.select(
        "txn_id", "from_account", "to_account", "amount_usd", "currency_paid", "payment_type", "sender_location",
        "receiver_location", "label", "pattern"), "txn_id")
    save(alerts, "alerts", source)
    save(spark.createDataFrame(why).withColumn("source", F.lit(source)), "alert_factors", source)

    counts = {t: spark.read.format("delta").load(table_path("gold", t)).where(F.col("source") == source).count()
              for t in ("scores", "alerts", "alert_factors")}
    hits = spark.read.format("delta").load(table_path("gold", "alerts")).where(F.col("source") == source).agg(F.sum("label")).first()[0]
    print(f"{source}: model version {scorer.version}, {counts}, {hits:,} alerts illicit "
          f"({hits / counts['alerts']:.1%}), {time.time() - start:.1f}s", flush=True)
    if counts["scores"] != test.sum() or counts["alert_factors"] != counts["alerts"] * FACTORS:
        raise ValueError(f"{source}: row counts do not match")
    spark.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES)
    only = ap.parse_args().source
    for source in [only] if only else SOURCES:
        run(source)


if __name__ == "__main__":
    main()
