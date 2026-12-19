"""Daily PageRank and connected components.

The snapshot for a day uses only edges from earlier days. An edge is a distinct
(sender, receiver) pair without self transfers, so a snapshot is about a million
edges at most and SciPy computes it in memory. GraphFrames gives the same values
(tests/test_features.py) but takes about a minute per day.
"""
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from scipy.sparse import coo_matrix
from scipy.sparse.csgraph import connected_components

PAGERANK_ITERATIONS = 10
SCHEMA = "day date, account string, pagerank double, component long, component_size long"


def pagerank(src, dst, n):
    """Static PageRank as GraphX defines it: reset 0.15, ranks scaled to sum to n."""
    out = np.bincount(src, minlength=n)
    rank = np.ones(n)
    for _ in range(PAGERANK_ITERATIONS):
        rank = 0.15 + 0.85 * np.bincount(dst, weights=rank[src] / out[src], minlength=n)
    return rank * n / rank.sum()


def daily_snapshots(spark, txns):
    """One row per (day, account active that day) with the state at the end of the previous day.

    Accounts never seen before that day have no row.
    """
    edges = (txns.where("not is_self").groupBy("from_account", "to_account")
             .agg(F.min("day").alias("first_day")).toPandas().sort_values("first_day", kind="stable"))
    active = txns.select("day", F.col("from_account").alias("account")).union(
        txns.select("day", "to_account")).distinct().toPandas()

    codes, names = pd.factorize(pd.concat([edges["from_account"], edges["to_account"]], ignore_index=True))
    src, dst = codes[: len(edges)], codes[len(edges):]
    first_day = edges["first_day"].to_numpy(dtype="datetime64[D]")
    active["code"] = pd.Index(names).get_indexer(active["account"])  # -1: only self transfers
    active = active[active["code"] >= 0]

    parts = []
    for day, group in active.groupby("day"):
        m = np.searchsorted(first_day, np.datetime64(day), side="left")  # edges strictly before day
        if m == 0:
            continue
        seen, local = np.unique(np.concatenate([src[:m], dst[:m]]), return_inverse=True)
        s, d, n = local[:m], local[m:], len(seen)
        rank = pagerank(s, d, n)
        _, comp = connected_components(coo_matrix((np.ones(m, dtype=np.int8), (s, d)), shape=(n, n)), directed=False)
        size = np.bincount(comp)
        pos = np.searchsorted(seen, group["code"])
        known = (pos < n) & (seen[np.minimum(pos, n - 1)] == group["code"].to_numpy())
        pos = pos[known]
        parts.append(pd.DataFrame({
            "day": day, "account": group["account"].to_numpy()[known], "pagerank": rank[pos],
            "component": comp[pos].astype("int64"), "component_size": size[comp[pos]].astype("int64")}))
    if not parts:
        return spark.createDataFrame([], SCHEMA)
    return spark.createDataFrame(pd.concat(parts, ignore_index=True), SCHEMA)


def graphframes_snapshot(edges):
    """The same snapshot from GraphFrames, for checking. edges: distinct src, dst."""
    from graphframes import GraphFrame

    g = GraphFrame(edges.select(F.col("src").alias("id")).union(edges.select("dst")).distinct(), edges)
    ranks = g.pageRank(maxIter=PAGERANK_ITERATIONS).vertices.select("id", "pagerank")
    return ranks.join(g.connectedComponents(), "id")
