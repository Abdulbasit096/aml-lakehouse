"""Spark session and storage paths shared by every job."""
import os
import subprocess
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[3]
RAW = ROOT / "data" / "raw"
REFERENCE = ROOT / "reference"
STORAGE_ROOT = os.environ.get("STORAGE_ROOT") or str(ROOT / "data" / "delta")

# Keep in step with pyproject.toml.
PACKAGES = "io.delta:delta-spark_2.12:3.3.3,io.graphframes:graphframes-spark3_2.12:0.12.3"


def table_path(layer: str, name: str) -> str:
    return f"{STORAGE_ROOT}/{layer}/{name}"


def get_spark(app: str = "aml", packages: str = "", **config) -> SparkSession:
    """config: extra settings with "__" for ".", for example spark__sql__x=1."""
    if sys.platform == "darwin" and "JAVA_HOME" not in os.environ:
        os.environ["JAVA_HOME"] = subprocess.check_output(
            ["/usr/libexec/java_home", "-v", "17"], text=True
        ).strip()
    # PySpark converts collected timestamps to the process time zone, not the session one.
    os.environ["TZ"] = "UTC"
    time.tzset()
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[6]"))
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "6g"))
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.jars.packages", ",".join(filter(None, [PACKAGES, packages])))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", "24")
    )
    for key, value in config.items():
        builder = builder.config(key.replace("__", "."), value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
