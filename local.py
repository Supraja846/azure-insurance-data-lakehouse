"""Start a loopback-only local Spark session with checksum-pinned Delta jars."""

import hashlib
import os
import sys
import urllib.request
from pathlib import Path

from pyspark.sql import SparkSession

JARS = {
    "delta-spark_2.12-3.3.1.jar": "91562c604eeac59b9548865a4e93d4bf9e70762dd97894e6820395c2d941f710",
    "delta-storage-3.3.1.jar": "5c2fd58a6530a57a0ed67e21cff5f90e2a3148a9cb1d8aac61dc670c4c402357",
}


def session():
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    cache = Path.home() / ".cache" / "insurance-demo"
    cache.mkdir(parents=True, exist_ok=True)
    for name, digest in JARS.items():
        path = cache / name
        if not path.exists():
            artifact = name.split("-3.3.1")[0]
            url = (
                f"https://repo.maven.apache.org/maven2/io/delta/{artifact}/3.3.1/{name}"
            )
            with urllib.request.urlopen(url, timeout=90) as response:
                data = response.read()
            if hashlib.sha256(data).hexdigest() != digest:
                raise ValueError(name)
            path.write_bytes(data)
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ValueError(f"Invalid jar checksum: {path}")
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Claims close")
        .config("spark.jars", ",".join((cache / n).as_uri() for n in JARS))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
