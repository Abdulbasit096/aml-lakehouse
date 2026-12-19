"""The streaming features must equal the batch features."""

import pytest
from pyspark.sql import functions as F

from aml.features.build import DAY, GRAPH_FEATURES, TRANSACTION_FEATURES, build_features
from aml.serve.live import LiveFeatures
from tests.test_features import RAW, T0, make_rows


@pytest.mark.parametrize("hub_cap", [3, 1000])
def test_live_features_equal_batch(spark, hub_cap):
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    df = (spark.createDataFrame(make_rows(n=500, accounts=12), RAW).withColumn("ts", F.timestamp_seconds("t"))
          .withColumn("day", F.to_date("ts")).withColumn("is_self", F.col("from_account") == F.col("to_account"))
          .withColumn("log_amount", F.log1p("amount_usd")))
    batch = {r.txn_id: r for r in build_features(spark, df, hub_cap=hub_cap).collect()}
    spark.catalog.clearCache()
    rows = [r.asDict() for r in df.orderBy("t").collect()]
    start = T0 + 5 * DAY + 13 * 3600  # mid-day, as the real test periods start
    live = LiveFeatures(hub_cap)
    live.seed(((r["t"], r["from_account"], r["to_account"], r["amount_usd"]) for r in rows if r["t"] < start), start)
    checked = 0
    for r in rows:
        if r["t"] >= start:
            got = live.features(r)
            for k in TRANSACTION_FEATURES + GRAPH_FEATURES:
                want = batch[r["txn_id"]][k]
                assert got[k] == (pytest.approx(want, rel=1e-9) if isinstance(want, float) else want), (k, r)
            checked += 1
    assert checked > 100 and sum(r.cycles_4 for r in batch.values()) > 0


def test_late_payment_is_rejected():
    live = LiveFeatures()
    live.seed([(100, "a", "b", 1.0)], 200)
    with pytest.raises(ValueError, match="arrived after"):
        live.seed([(99, "a", "b", 1.0)], 200)
