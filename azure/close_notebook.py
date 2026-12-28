# Databricks notebook source
"""Optional full-snapshot adapter for a dedicated cluster with ADLS access."""

import json
import sys
import tempfile
from pathlib import Path
from uuid import uuid4

# Configure the Git folder root in the activity parameters.
dbutils.widgets.text("project", "")
dbutils.widgets.text("landing", "")
dbutils.widgets.text("target", "")
project = dbutils.widgets.get("project")
landing = dbutils.widgets.get("landing").rstrip("/")
target = dbutils.widgets.get("target").rstrip("/")
if not project.startswith("/Workspace/") or not all(
    path.startswith("abfss://") for path in [landing, target]
):
    raise ValueError("Supply the project folder and two ADLS URLs")
sys.path.insert(0, project)
from run import process

# Dedicated single-node demo only. Read a complete small export each time.
run_id = uuid4().hex
prefix = f"{target}/snapshots/{run_id}"
with tempfile.TemporaryDirectory() as d:
    source = Path(d) / "input"
    source.mkdir()
    for item in dbutils.fs.ls(landing):
        if item.name.endswith((".csv", ".json")):
            if not dbutils.fs.cp(item.path, (source / item.name).as_uri()):
                raise IOError(item.path)
    lake = Path(d) / "lake"
    # Resolve local Delta paths on the driver's file system.
    record = process(spark, source, lake)
    out = lake / record["snapshot"]
    for table in [
        "bronze",
        "silver/events",
        "silver/policies",
        "quarantine",
        "gold/claims",
        "gold/summary",
    ]:
        frame = spark.read.format("delta").load((out / table).as_uri())
        frame.write.format("delta").save(f"{prefix}/{table}")
    for name in ["summary.csv", "report.html"]:
        if not dbutils.fs.cp((out / name).as_uri(), f"{prefix}/{name}"):
            raise IOError(name)
    record["snapshot"] = prefix
    if not dbutils.fs.put(prefix + "/manifest.json", json.dumps(record), False):
        raise IOError("Incomplete snapshot")
dbutils.notebook.exit(prefix)
