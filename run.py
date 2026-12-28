"""Single-writer micro-batch close. The manifest is the publication boundary."""

import argparse
import csv
import hashlib
import json
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from pyspark.sql import functions as F

HERE = Path(__file__).resolve().parent
FIELDS = ["kind", "event_id", "reference", "event_date", "amount", "product"]
MONEY = {"claim": "incurred", "payment": "paid", "recovery": "recovered"}


def ingest(spark, file):
    with file.open(newline="", encoding="utf-8") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != FIELDS:
            raise ValueError(f"Schema drift: {file.name}")
        rows = []
        for line, row in enumerate(reader, 2):
            if len(row) != len(FIELDS):
                raise ValueError(f"Malformed row {line}")
            rows.append((*row, file.stem, line))
    if not rows:
        raise ValueError("Empty batch")
    return spark.createDataFrame(rows, FIELDS + ["batch", "line_no"])


def reconcile(events, summary, controls):
    # Only small group-level control totals are collected on the driver.
    groups = (
        events.groupBy("batch", "kind", "reason")
        .agg(F.count("*").alias("rows"), F.sum("value_inr").alias("total"))
        .collect()
    )
    accepted = {k: Decimal(0) for k in MONEY}
    audits = []
    for batch, expected in controls.items():
        subset = [g for g in groups if g.batch == batch]
        count = sum(g.rows for g in subset)
        if count != expected["rows"]:
            raise ValueError(f"Row count mismatch in {batch}")
        rejected = sum(g.rows for g in subset if g.reason)
        audit = {
            "batch": batch,
            "rows": count,
            "rejected": rejected,
            "accepted": count - rejected,
        }
        for kind in MONEY:
            values = [g for g in subset if g.kind == kind]
            kept = sum((g.total or 0 for g in values if not g.reason), Decimal(0))
            held = sum((g.total or 0 for g in values if g.reason), Decimal(0))
            if kept + held != Decimal(expected[kind]):
                raise ValueError(f"Control mismatch: {batch} {kind}")
            accepted[kind] += kept
            audit[kind] = {"accepted": str(kept), "held": str(held)}
        audits.append(audit)
    for kind, field in MONEY.items():
        if sum(row[field] for row in summary) != accepted[kind]:
            raise ValueError(f"Gold mismatch: {field}")
    return audits


def process(spark, source, root):
    root.mkdir(parents=True, exist_ok=True)
    current = root / "current.json"
    old = json.loads(current.read_text()) if current.exists() else {"hashes": {}}
    hashes = dict(old["hashes"])
    controls = dict(old.get("controls", {}))
    files = sorted(source.glob("*.csv"))
    if not files:
        raise ValueError("No input batches")
    bronze = None
    for file in files:
        batch = file.stem
        if len(batch) != 3 or not batch.isdigit():
            raise ValueError("Expected NNN.csv")
        control = file.with_suffix(".json")
        digest = hashlib.sha256(
            file.read_bytes() + b"\0" + control.read_bytes()
        ).hexdigest()
        if batch in hashes:
            if hashes[batch] != digest:
                raise ValueError(f"Changed batch {batch}")
            continue
        if hashes and batch <= max(hashes):
            raise ValueError("Send late events in a new batch")
        incoming = ingest(spark, file)
        if bronze is None and old["hashes"]:
            bronze = spark.read.format("delta").load(
                (root / old["snapshot"] / "bronze").resolve().as_uri()
            )
        bronze = incoming if bronze is None else bronze.unionByName(incoming)
        controls[batch] = json.loads(control.read_text())
        hashes[batch] = digest
    if bronze is None:
        return old

    snapshot = "snapshots/" + uuid4().hex
    output = root / snapshot

    def write(frame, table):
        frame.coalesce(1).write.format("delta").save(
            (output / table).resolve().as_uri()
        )

    def transform(name):
        return spark.sql((HERE / "sql" / (name + ".sql")).read_text())

    bronze.createOrReplaceTempView("bronze")
    events = transform("classify").cache()
    try:
        events.where("reason is null").createOrReplaceTempView("accepted")
        rejected = events.where("reason is not null")
        policies = transform("policies")
        policies.createOrReplaceTempView("policies")
        claims = transform("claims").cache()
        try:
            claims.createOrReplaceTempView("claims")
            summary = transform("summary").orderBy("loss_month", "product")
            rows = [r.asDict() for r in summary.collect()]
            audits = reconcile(events, rows, controls)
            if claims.where("paid > incurred or recovered > paid").take(1):
                raise ValueError("Cash exceeds demo contract")
            for table, frame in [
                ("bronze", bronze),
                ("silver/events", spark.table("accepted")),
                ("silver/policies", policies),
                ("quarantine", rejected),
                ("gold/claims", claims),
                ("gold/summary", summary),
            ]:
                write(frame, table)
            reasons = {
                r.reason: r["count"]
                for r in rejected.groupBy("reason").count().collect()
            }
            with (output / "summary.csv").open("w", newline="") as stream:
                writer = csv.DictWriter(stream, fieldnames=summary.columns)
                writer.writeheader()
                writer.writerows(rows)
            record = {
                "snapshot": snapshot,
                "hashes": hashes,
                "controls": controls,
                "audits": audits,
                "reasons": reasons,
                "summary": rows,
            }
            manifest = output / "manifest.json"
            manifest.write_text(json.dumps(record, default=str, indent=2))
            from report import render

            (output / "report.html").write_text(render(record))
            temp = root / "next.json"
            temp.write_bytes(manifest.read_bytes())
            temp.replace(current)
            return json.loads(current.read_text())
        finally:
            claims.unpersist()
    finally:
        events.unpersist()


if __name__ == "__main__":
    from local import session

    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=Path, default=HERE / "demo")
    parser.add_argument("--lake", type=Path, default=HERE / "lake")
    args = parser.parse_args()
    spark = session()
    try:
        result = process(spark, args.input.resolve(), args.lake.resolve())
        print("Exceptions:", result["reasons"])
        print("Open", args.lake / result["snapshot"] / "report.html")
    finally:
        spark.stop()
