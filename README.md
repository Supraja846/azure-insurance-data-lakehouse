# Insurance claims lakehouse

**Which policy covered a late claim, and can finance trust the cash totals?** This small PySpark project answers both questions with a reproducible month-end close. It uses synthetic INR transactions, six Delta tables and a standalone HTML report. Everything in the default run executes locally.

| Received | Accepted | Quarantined | Gross paid | Recovered | Net paid |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 16 | 13 | 3 | ₹150,000.25 | ₹25,000.00 | **₹125,000.25** |

[See the audited output](docs/example.json) · [Downloadable report](docs/claims-close.html) · [Azure design](azure/README.md)

```mermaid
flowchart LR
    A[CSV + control totals] --> B[Bronze events]
    B --> C{Spark SQL rules}
    C --> D[Quarantine]
    C --> E[Silver events and policy history]
    E --> F[Gold claim balances]
    F --> G[Monthly close]
    D --> H{Reconcile}
    G --> H
    A --> H
    H -->|Balanced| I[Publish manifest and report]
    H -->|Mismatch| J[Keep prior snapshot]
```

## Run in a few minutes

Use Python 3.11 or 3.12, Java 17 and a POSIX shell. The first run downloads two checksum-pinned Delta libraries from Maven Central. No cloud account, credentials, container runtime or paid API is needed.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python run.py
python -m unittest discover -s tests -v
```

Open the printed report path in a browser. For a BI tool, import the adjacent summary.csv and set currency columns to decimal. Run the same command twice to verify that the snapshot ID stays unchanged. To watch the close change, use a fresh temporary folder.

```bash
work=$(mktemp -d)
mkdir "$work/input"
cp demo/001.* "$work/input/"
python run.py --input "$work/input" --lake "$work/lake"
cp demo/002.* "$work/input/"
python run.py --input "$work/input" --lake "$work/lake"
cat "$work/lake/current.json"
```

## Follow one exception

Batch 002 contains two copies of T4. Keeping both would add ₹60,000 to payments for C3. The classifier keeps the first occurrence and records the other in quarantine. A further ₹500 references an unknown claim, while T5 has no parsable amount. The payment control for this batch is ₹145,500. Accepted payments account for ₹85,000 and held numeric values account for ₹60,500. The invalid amount remains visible for review.

The same batch contains C4, a January loss reported after policy P1 changed product. Its product stays Motor. C3 falls under Motor Plus. February's second payment against C1 contributes to the January loss cohort.

## Design notes

* **Input contract.** A three-digit CSV batch has one matching JSON containing row count and sums of decimal-castable amounts by feed, including numeric exceptions. Preserve the six headers in order. IDs are immutable within a feed, except policies have one version per effective date. The first row reserves a key even when rejected. Corrections require review and a fresh rebuild. This demo excludes refunds, negative adjustments and multiple currencies.
* **Classification.** [Spark SQL](sql/classify.sql) assigns one reason per reject. A missing parent can resolve when a later batch brings an earlier effective event. Each rebuild rechecks all references.
* **Time.** [Policy history](sql/policies.sql) uses inclusive start and exclusive end dates. [Claim balances](sql/claims.sql) group cash movements before joining. [Summary](sql/summary.sql) reports by loss month and product at loss. The simplified contract requires recoveries ≤ paid ≤ incurred.
* **Publication.** Readers resolve lake/current.json once. Its snapshot contains bronze, silver/events, silver/policies, quarantine, gold/claims and gold/summary. Each is a separate Delta table. The local manifest flips only after checks and writes succeed. Incomplete folders may remain after a failed write. Leave them out of queries.
* **Scope.** A single writer fingerprints each batch and ingests only new files. Each publication rebuilds the complete small snapshot. This trades extra storage for simple recovery. CSV parsing on the driver, one output partition and local rename semantics suit this demo. For larger workloads use distributed landing with stable source sequence IDs, keyed incremental merges and a transactionally updated snapshot registry. There is no database CDC connector.

The tests exercise the actual Spark engine and Delta readback, late arrivals, duplicated cash, header drift, invalid controls and replay protection.
