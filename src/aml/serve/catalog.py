"""Register the lakehouse tables in a local Hive metastore for SQL access.

    python -m aml.serve.catalog    # then: make thrift
"""
from aml.common.spark import ROOT, STORAGE_ROOT, get_spark, table_path

TABLES = {
    "fact_transactions": ("silver", "transactions"), "dim_account": ("silver", "dim_account"), "dim_date": ("silver", "dim_date"),
    "features_graph": ("gold", "features"), "scores": ("gold", "scores"), "alerts": ("gold", "alerts"),
    "alert_factors": ("gold", "alert_factors"), "stream_scores": ("gold", "stream_scores"),
}
HIVE = {
    "spark__sql__catalogImplementation": "hive",
    "spark__sql__warehouse__dir": f"{STORAGE_ROOT}/warehouse",
    "spark__hadoop__javax__jdo__option__ConnectionURL": f"jdbc:derby:;databaseName={ROOT}/data/metastore;create=true",
}


def main():
    spark = get_spark("catalog", **HIVE)
    spark.sql("create database if not exists aml")
    for name, (layer, table) in TABLES.items():
        path = table_path(layer, table)
        try:
            spark.read.format("delta").load(path)
        except Exception:  # the table has not been built yet
            print(f"aml.{name}: skipped, nothing at {path}")
            continue
        spark.sql(f"drop table if exists aml.{name}")  # external, so the data stays
        spark.sql(f"create table aml.{name} using delta location '{path}'")
        print(f"aml.{name}: {spark.table(f'aml.{name}').count():,} rows")
    spark.stop()


if __name__ == "__main__":
    main()
