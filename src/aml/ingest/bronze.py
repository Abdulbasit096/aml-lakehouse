"""Load raw CSVs into bronze Delta tables, unchanged.

Every source column is kept as a string. Casting happens in silver, so a value
that does not parse can be quarantined with its original text.

    python -m aml.ingest.bronze [--limit N]   # N rows per source, to *_sample tables
"""
import argparse
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from aml.common.spark import RAW, get_spark, table_path

# file, expected header, our column names (by position: AMLworld has two "Account" columns)
SOURCES = {
    "amlworld_hi_small": (
        RAW / "amlworld" / "HI-Small_Trans.csv",
        "Timestamp,From Bank,Account,To Bank,Account,Amount Received,Receiving Currency,"
        "Amount Paid,Payment Currency,Payment Format,Is Laundering",
        ["timestamp", "from_bank", "from_account", "to_bank", "to_account", "amount_received",
         "receiving_currency", "amount_paid", "payment_currency", "payment_format", "is_laundering"],
    ),
    "samld": (
        RAW / "samld" / "SAML-D.csv",
        "Time,Date,Sender_account,Receiver_account,Amount,Payment_currency,Received_currency,"
        "Sender_bank_location,Receiver_bank_location,Payment_type,Is_laundering,Laundering_type",
        ["time", "date", "sender_account", "receiver_account", "amount", "payment_currency",
         "received_currency", "sender_bank_location", "receiver_bank_location", "payment_type",
         "is_laundering", "laundering_type"],
    ),
}


def count_data_lines(path) -> int:
    """Lines in the file minus the header. Counts a last line with no newline."""
    n, last = 0, b"\n"
    with open(path, "rb") as f:
        while chunk := f.read(1 << 24):
            n += chunk.count(b"\n")
            last = chunk[-1:]
    return n + (last != b"\n") - 1


def ingest(spark, path, header: str, columns: list[str], out: str, limit: int | None = None) -> int:
    with open(path, encoding="utf-8-sig") as f:
        found = f.readline().rstrip("\r\n")
    if found != header:
        raise ValueError(f"{path}: unexpected header\n  found    {found}\n  expected {header}")

    schema = StructType([StructField(c, StringType()) for c in columns])
    df = spark.read.csv(str(path), header=True, schema=schema, enforceSchema=True, mode="PERMISSIVE")
    if limit:
        df = df.limit(limit)
    (
        df.withColumn("source_file", F.lit(path.name))
        .withColumn("ingested_at", F.current_timestamp())
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(out)
    )

    rows = spark.read.format("delta").load(out).count()
    expected = count_data_lines(path)
    if limit:
        expected = min(limit, expected)
    if rows != expected:
        raise ValueError(f"{path}: bronze has {rows} rows, source has {expected}")
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int)
    limit = ap.parse_args().limit
    spark = get_spark("bronze")
    for name, (path, header, columns) in SOURCES.items():
        start = time.time()
        out = table_path("bronze", name + ("_sample" if limit else ""))
        rows = ingest(spark, path, header, columns, out, limit)
        print(f"{name}: {rows:,} rows match source, {time.time() - start:.1f}s -> {out}")
    spark.stop()


if __name__ == "__main__":
    main()
