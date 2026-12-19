import pytest

from aml.ingest.bronze import count_data_lines, ingest


def test_keeps_bad_values_and_counts_rows(spark, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("A,A\n010,1.5\n,not-a-number\n3,")  # empty fields, no final newline
    out = str(tmp_path / "out")
    assert count_data_lines(src) == 3
    assert ingest(spark, src, "A,A", ["bank", "amount"], out) == 3
    rows = {(r.bank, r.amount) for r in spark.read.format("delta").load(out).collect()}
    assert rows == {("010", "1.5"), (None, "not-a-number"), ("3", None)}


def test_rejects_changed_header(spark, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("B,A\n1,2\n")
    with pytest.raises(ValueError, match="unexpected header"):
        ingest(spark, src, "A,B", ["a", "b"], str(tmp_path / "out"))
