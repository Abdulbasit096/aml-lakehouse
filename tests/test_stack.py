"""Delta and GraphFrames must both work in the same Spark session."""


def test_delta_round_trip(spark, tmp_path):
    path = str(tmp_path / "t")
    spark.range(10).write.format("delta").save(path)
    assert spark.read.format("delta").load(path).count() == 10


def test_graphframes_pagerank_and_components(spark, tmp_path):
    from graphframes import GraphFrame

    spark.sparkContext.setCheckpointDir(str(tmp_path))
    v = spark.createDataFrame([("a",), ("b",), ("c",), ("d",), ("e",)], ["id"])
    e = spark.createDataFrame([("a", "b"), ("c", "b"), ("d", "e")], ["src", "dst"])
    g = GraphFrame(v, e)
    ranks = {r["id"]: r["pagerank"] for r in g.pageRank(maxIter=5).vertices.collect()}
    assert max(ranks, key=ranks.get) == "b"
    assert g.connectedComponents().select("component").distinct().count() == 2


def test_collected_timestamps_stay_utc(spark):
    row = spark.sql("select timestamp'2022-09-01 00:20:00' as ts").first()
    assert str(row.ts) == "2022-09-01 00:20:00"
