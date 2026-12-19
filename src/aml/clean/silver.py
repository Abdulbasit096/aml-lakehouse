"""Bronze to silver: one transaction schema for both datasets.

Exact duplicates are dropped, rows that fail a check go to silver/quarantine with
the reason, and everything else goes to silver/transactions.

    python -m aml.clean.silver [--source NAME]
"""
import argparse
import csv
import time

from pyspark import StorageLevel
from pyspark.sql import functions as F

from aml.common.spark import REFERENCE, get_spark, table_path
from aml.ingest.bronze import SOURCES

# SAML-D currency names that differ from AMLworld's. Only used for the label column.
SAMLD_ISO = {
    "UK pounds": "GBP", "Euro": "EUR", "Turkish lira": "TRY", "Swiss franc": "CHF", "Dirham": "AED",
    "Pakistani rupee": "PKR", "Naira": "NGN", "US dollar": "USD", "Yen": "JPY",
    "Moroccan dirham": "MAD", "Mexican Peso": "MXN", "Albanian lek": "ALL", "Indian rupee": "INR",
}


def read_reference(name):
    with open(REFERENCE / name) as f:
        return list(csv.DictReader(line for line in f if not line.startswith("#")))


def literal_map(d):
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])


def amlworld(df):
    rates = read_reference("exchange_rates.csv")
    iso = literal_map({r["currency"]: r["iso"] for r in rates})
    usd = literal_map({r["currency"]: float(r["usd_per_unit"]) for r in rates})
    return df.select(
        "row_hash",
        F.to_timestamp("timestamp", "yyyy/MM/dd HH:mm").alias("ts"),
        F.col("from_bank"), F.col("from_account").alias("from_id"),
        F.col("to_bank"), F.col("to_account").alias("to_id"),
        F.col("amount_paid").cast("double").alias("amount"),
        usd[F.col("payment_currency")].alias("usd_rate"),
        iso[F.col("payment_currency")].alias("currency_paid"),
        iso[F.col("receiving_currency")].alias("currency_received"),
        F.lower("payment_format").alias("payment_type"),
        F.lit(None).cast("string").alias("sender_location"),
        F.lit(None).cast("string").alias("receiver_location"),
        F.col("is_laundering").alias("label_text"),
        F.lit(None).cast("string").alias("pattern"),
    )


def samld(df):
    # The authors do not state the unit of Amount. Its median is about the same for every
    # currency name, so all amounts are treated as pounds (see docs/PROGRESS.md).
    gbp = next(float(r["usd_per_unit"]) for r in read_reference("exchange_rates.csv") if r["iso"] == "GBP")
    iso = literal_map(SAMLD_ISO)
    return df.select(
        "row_hash",
        F.to_timestamp(F.concat_ws(" ", "date", "time"), "yyyy-MM-dd HH:mm:ss").alias("ts"),
        F.lit("NA").alias("from_bank"), F.col("sender_account").alias("from_id"),
        F.lit("NA").alias("to_bank"), F.col("receiver_account").alias("to_id"),
        F.col("amount").cast("double").alias("amount"),
        F.lit(gbp).alias("usd_rate"),
        iso[F.col("payment_currency")].alias("currency_paid"),
        iso[F.col("received_currency")].alias("currency_received"),
        F.lower("payment_type").alias("payment_type"),
        F.col("sender_bank_location").alias("sender_location"),
        F.col("receiver_bank_location").alias("receiver_location"),
        F.col("is_laundering").alias("label_text"),
        F.col("laundering_type").alias("pattern"),
    )


MAPPERS = {"amlworld_hi_small": amlworld, "samld": samld}


def to_silver(bronze, source):
    """Return (transactions, quarantine, duplicate-free bronze)."""
    cols = SOURCES[source][2]
    # JSON keeps the field names, so a null in one column cannot look like a null in another.
    deduped = bronze.select(*cols).withColumn("row_hash", F.sha2(F.to_json(F.struct(*cols)), 256)).dropDuplicates(["row_hash"]).persist(StorageLevel.DISK_ONLY)
    high_risk = [r["location"] for r in read_reference("high_risk_locations.csv")]

    df = MAPPERS[source](deduped).withColumn(
        "reason",
        F.when(F.col("ts").isNull(), "bad timestamp")
        .when(F.col("from_bank").isNull() | F.col("from_id").isNull() | F.col("to_bank").isNull() | F.col("to_id").isNull(), "missing account")
        .when(F.col("amount").isNull() | F.isnan("amount") | (F.col("amount") <= 0), "bad amount")
        .when(F.col("currency_paid").isNull() | F.col("currency_received").isNull() | F.col("usd_rate").isNull(), "unknown currency")
        .when(F.col("label_text").isNull() | ~F.col("label_text").isin("0", "1"), "bad label"),
    )
    quarantine = deduped.join(df.where("reason is not null").select("row_hash", "reason"), "row_hash").select(
        F.lit(source).alias("source"), "reason", F.to_json(F.struct(*cols)).alias("raw_row"))

    location_known = F.col("sender_location").isNotNull() & F.col("receiver_location").isNotNull()
    good = df.where("reason is null").select(
        F.lit(source).alias("source"),
        F.xxhash64("row_hash").alias("txn_id"),
        "ts", F.unix_timestamp("ts").alias("t"), F.to_date("ts").alias("day"),
        F.concat_ws("_", "from_bank", "from_id").alias("from_account"),
        F.concat_ws("_", "to_bank", "to_id").alias("to_account"),
        "from_bank", "to_bank",
        (F.col("amount") * F.col("usd_rate")).alias("amount_usd"),
        F.log1p(F.col("amount") * F.col("usd_rate")).alias("log_amount"),
        "currency_paid", "currency_received",
        F.coalesce("payment_type", F.lit("unknown")).alias("payment_type"),
        F.coalesce("sender_location", F.lit("unknown")).alias("sender_location"),
        F.coalesce("receiver_location", F.lit("unknown")).alias("receiver_location"),
        (F.col("currency_paid") != F.col("currency_received")).alias("is_cross_currency"),
        F.when(location_known, F.col("sender_location") != F.col("receiver_location")).alias("is_cross_border"),
        F.when(location_known, F.col("sender_location").isin(high_risk) | F.col("receiver_location").isin(high_risk)).alias("is_high_risk_location"),
        F.col("label_text").cast("int").alias("label"),
        "pattern",  # the label under another name: for analysis only, never a feature
    ).withColumn("is_self", F.col("from_account") == F.col("to_account"))
    return good, quarantine, deduped


def save(df, layer, table, source):
    (df.write.format("delta").mode("overwrite").partitionBy("source")
     .option("replaceWhere", f"source = '{source}'").save(table_path(layer, table)))


def run(spark, source):
    start = time.time()
    bronze = spark.read.format("delta").load(table_path("bronze", source))
    good, quarantine, deduped = to_silver(bronze, source)
    save(good, "silver", "transactions", source)
    save(quarantine, "silver", "quarantine", source)

    def load(t):
        return spark.read.format("delta").load(table_path("silver", t)).where(F.col("source") == source)

    tx = load("transactions")
    accounts = tx.selectExpr("source", "from_account account", "from_bank bank_id").union(
        tx.selectExpr("source", "to_account", "to_bank")).distinct()
    save(accounts, "silver", "dim_account", source)
    days = tx.select("source", "day").distinct().withColumn("day_of_week", F.dayofweek("day")).withColumn("month", F.date_format("day", "yyyy-MM"))
    save(days, "silver", "dim_date", source)

    n_bronze, n_dedup = bronze.count(), deduped.count()
    n, ids = tx.agg(F.count("*"), F.countDistinct("txn_id")).first()
    n_bad = load("quarantine").count()
    deduped.unpersist()
    print(f"{source}: bronze {n_bronze:,} - duplicates {n_bronze - n_dedup:,} = {n_dedup:,}; "
          f"silver {n:,} + quarantine {n_bad:,} = {n + n_bad:,}; accounts {load('dim_account').count():,}; {time.time() - start:.1f}s")
    if n + n_bad != n_dedup or ids != n:
        raise ValueError(f"{source}: silver does not reconcile ({ids} distinct ids)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=SOURCES)
    only = ap.parse_args().source
    spark = get_spark("silver")
    for source in [only] if only else SOURCES:
        run(spark, source)
    spark.stop()


if __name__ == "__main__":
    main()
