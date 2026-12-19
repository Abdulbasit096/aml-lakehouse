"""Features are checked two ways: against a slow pure-Python definition, and by removing the future."""
import random
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from aml.features.build import DAY, GRAPH_FEATURES, HOUR, TRANSACTION_FEATURES, build_features
from aml.features.snapshots import daily_snapshots, graphframes_snapshot

T0 = int(datetime(2022, 9, 1, tzinfo=timezone.utc).timestamp())
RAW = ("source string, txn_id long, t long, from_account string, to_account string, amount_usd double, "
       "payment_type string, currency_paid string, currency_received string, is_cross_currency boolean, "
       "is_cross_border boolean, is_high_risk_location boolean, sender_location string, receiver_location string, "
       "label int, pattern string")


def make_rows(n=220, accounts=9, days=9, seed=7):
    """Few accounts and whole-hour times, so that cycles, repeats, self transfers and ties are common."""
    rng = random.Random(seed)
    names = [f"a{i}" for i in range(accounts)]
    return [("x", i, T0 + rng.randrange(days * 24) * HOUR, rng.choice(names), rng.choice(names),
             round(rng.uniform(1, 900), 2), "wire", "USD", "USD", False, None, None, "unknown", "unknown", 0, None)
            for i in range(n)]


def features(spark, rows, **kw):
    df = (spark.createDataFrame(rows, RAW).withColumn("ts", F.timestamp_seconds("t"))
          .withColumn("day", F.to_date("ts")).withColumn("is_self", F.col("from_account") == F.col("to_account"))
          .withColumn("log_amount", F.log1p("amount_usd")))
    out = {r.txn_id: r.asDict() for r in build_features(spark, df, **kw).collect()}
    spark.catalog.clearCache()
    return out


@pytest.fixture(autouse=True)
def few_partitions(spark):
    spark.conf.set("spark.sql.shuffle.partitions", "4")


def expected(rows, r):
    """The definitions, written directly. Every lookup is over rows strictly before r."""
    _, _, t, a, b, amount, *_ = r
    past = [p for p in rows if p[2] < t]
    real = [p for p in past if p[3] != p[4]]
    e = {}
    sent = [p for p in past if p[3] == a]
    for w, s in (("1h", HOUR), ("1d", DAY), ("7d", 7 * DAY)):
        inside = [p for p in sent if p[2] >= t - s]
        e[f"sent_count_{w}"], e[f"sent_usd_{w}"] = len(inside), sum(p[5] for p in inside)
    e["secs_since_last_sent"] = t - max(p[2] for p in sent) if sent else None
    e["amount_vs_sender_mean"] = amount / (sum(p[5] for p in sent) / len(sent)) if sent else None
    for side, acc in (("from", a), ("to", b)):
        for w, s in (("1d", DAY), ("7d", 7 * DAY)):
            into = [p for p in real if p[4] == acc and p[2] >= t - s]
            out = [p for p in real if p[3] == acc and p[2] >= t - s]
            e.update({f"{side}_in_degree_{w}": len(into), f"{side}_in_usd_{w}": sum(p[5] for p in into),
                      f"{side}_out_degree_{w}": len(out), f"{side}_fan_in_{w}": len({p[3] for p in into}),
                      f"{side}_fan_out_{w}": len({p[4] for p in out})})
    day = [p for p in real if p[2] >= t - DAY]

    def paths(node, after, hops, seen):
        if hops == 0:
            return int(node == a)
        return sum(paths(p[4], p[2], hops - 1, seen | {p[4]}) for p in day
                   if p[3] == node and p[2] > after and (p[4] == a if hops == 1 else p[4] not in seen | {a}))

    for k in (2, 3, 4):
        e[f"cycles_{k}"] = paths(b, -1, k - 1, {b}) if a != b else 0
    return e


def test_features_match_definitions(spark):
    rows = make_rows()
    got = features(spark, rows, hub_cap=10**6)
    assert len(got) == len(rows)
    totals = {}
    for r in rows:
        for k, v in expected(rows, r).items():
            assert got[r[1]][k] == (None if v is None else pytest.approx(v, abs=1e-6)), (k, r)
            totals[k] = totals.get(k, 0) + (v or 0)
    assert all(totals.values()), totals  # the data exercises every feature


def test_no_feature_reads_the_present_or_future(spark):
    """Removing every other row at or after r's timestamp must not change any feature of r."""
    rows = make_rows()
    full = features(spark, rows, hub_cap=3)
    times = [r[2] for r in rows]
    ties = sorted((r for r in rows if times.count(r[2]) > 1 and r[3] != r[4]), key=lambda r: r[2])
    for r in (ties[len(ties) // 2], ties[-1]):
        alone = features(spark, [p for p in rows if p[2] < r[2]] + [r], hub_cap=3)[r[1]]
        for k in TRANSACTION_FEATURES + GRAPH_FEATURES:
            assert alone[k] == (pytest.approx(full[r[1]][k]) if isinstance(full[r[1]][k], float) else full[r[1]][k]), k


def test_snapshots_match_graphframes(spark, tmp_path):
    spark.sparkContext.setCheckpointDir(str(tmp_path))
    rng = random.Random(1)
    pairs = [(f"a{rng.randrange(60)}", f"a{rng.randrange(60)}") for _ in range(45)]
    rows = [(T0 + (i % 3) * DAY, s, d) for i, (s, d) in enumerate(pairs)] + [(T0 + 3 * DAY, f"a{i}", "new") for i in range(60)]
    df = spark.createDataFrame(rows, "t long, from_account string, to_account string").withColumn(
        "day", F.to_date(F.timestamp_seconds("t"))).withColumn("is_self", F.col("from_account") == F.col("to_account"))
    ours = {r.account: r for r in daily_snapshots(spark, df).where("day = '2022-09-04'").collect()}
    edges = spark.createDataFrame(sorted({(s, d) for s, d in pairs if s != d}), ["src", "dst"])
    theirs = graphframes_snapshot(edges).collect()
    assert "new" not in ours and set(ours) == {r.id for r in theirs}
    groups = {}
    for r in theirs:
        groups.setdefault(r.component, set()).add(r.id)
    assert len(groups) > 1
    for r in theirs:
        assert ours[r.id].pagerank == pytest.approx(r.pagerank, rel=1e-9)
        assert ours[r.id].component_size == len(groups[r.component])
        assert {a for a in ours if ours[a].component == ours[r.id].component} == groups[r.component]
