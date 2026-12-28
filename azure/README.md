# Optional Azure mapping

The free local demo needs no Azure resources. This directory contains a design and starter configuration, untested in Azure. Provisioning services may cost money. There is no deployment script or trigger.

1. The landing zone in ADLS Gen2 receives a complete set of immutable CSV and JSON pairs. Use separate input and output paths. A service identity needs input read and output write, with access limited to the two prefixes.
2. The ADF pipeline definition expects a linked service named InsuranceDatabricks. Supply the absolute workspace Git folder path, a landing abfss URL and a target abfss URL. The folder should contain the imported Python notebook and the repository's Python and SQL files. Adjust the workspace notebook path to match its imported name.
3. The notebook adapter targets dedicated single-node compute with Delta, driver-local file access and ADLS permissions. It copies the small export locally, calls the reconciliation code and copies each Delta dataset to a new remote snapshot. Use the notebook return value as the published path. Ignore prefixes without manifest.json. This adapter rebuilds from all source batches and creates a fresh remote snapshot on each invocation.
4. A Databricks SQL consumer can expose the published gold/summary Delta path as a view. A Power BI report could plot gross and net payments by loss month with a product slicer. The included HTML report provides the local equivalent.

Before any shared deployment, test workspace permissions, switch driver staging to distributed reads, enforce a run registry keyed by source version, add retention and validate the output against docs/example.json. Avoid selecting a snapshot by lexicographic directory order.
