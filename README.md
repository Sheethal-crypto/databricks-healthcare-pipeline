# Config-Driven Medallion Pipeline on Databricks Free Edition

An end-to-end healthcare data pipeline built entirely on free tiers: Databricks Free Edition and the Azure SQL free offer. Three source systems flow through bronze, silver, and gold layers into governed, incrementally loaded Delta tables, orchestrated as one job.

The whole thing is metadata-driven. Every source is a JSON block in `config/sources.json`; the bronze and silver notebooks are generic engines that read it. Adding a source means editing config, not code.

## Architecture

```
CSV files (Synthea patients, encounters)   ──┐
FHIR R4 JSON bundles                       ──┼──> UC Volume (raw zone)
                                             │        │
Azure SQL Server (providers)  ── Lakehouse ──┘        v
                                 Federation      bronze (raw + audit cols)
                                                      v
                                                 silver (cleaned, deduped, merged)
                                                      v
                                                 gold (business metrics)
```

All tables are Delta (parquet plus a transaction log). The raw zone is a Unity Catalog Volume holding the original files untouched, so every downstream layer can be replayed.

## Incremental load

Three mechanisms, matched to source type:

- Files: Auto Loader with checkpoints. Reruns pick up only new files.
- SQL Server: high watermark on `modified_date`, fetched via Lakehouse Federation and MERGEd into bronze. The watermark is recomputed from bronze itself each run, so there is no separate state to drift and failed runs self-heal.
- Bronze to silver: Structured Streaming over the bronze Delta tables with `availableNow` triggers. Delta's transaction log tells each stream exactly which commits are new, so incremental processing needs no custom bookkeeping.

Gold rebuilds in full each run. The aggregates are small and the incremental work already happened upstream. At scale the move is Change Data Feed or materialized views.

One exception worth noting: the federated source reaches silver through a batch MERGE rather than a stream, because its bronze table is maintained by MERGE and Delta streams require append-only sources.

## Governance

- Access granted at the gold layer only
- Column mask on patient city (policy-based, no data copies)
- Lineage captured automatically by Unity Catalog
- SQL credentials stored in the Unity Catalog connection, not in code
- A `run_log` table records rows per layer, source, and run; the query at the end of `04_governance.sql` shows exactly what each run picked up

## Repo layout

```
notebooks/
  00_setup.sql        catalog, schemas, volumes, federation connection
  01_bronze.py        generic ingestion engine (Auto Loader + watermark MERGE)
  02_silver.py        generic cleaning engine (config rules + custom steps)
  03_gold.sql         business metrics
  04_governance.sql   grants, mask, monitoring query
config/
  sources.json        all source definitions and cleaning rules
scripts/
  make_inserts.py     loads Synthea providers.csv into Azure SQL
  make_batch3.py      generates an increment for live demos
```

## Data

Synthea synthetic healthcare data (https://synthetichealth.github.io/synthea), the 100-patient sample: patients and encounters as CSV, FHIR R4 bundles as JSON, and the provider directory loaded into Azure SQL as the database source. Synthetic data, so no privacy concerns.

## Running it

1. Run `00_setup.sql` after filling in your Azure SQL server, database, and credentials. Confirm the federation test query returns before going further.
2. Upload the Synthea CSVs and FHIR files into the landing volume, one folder per entity, and load providers into Azure SQL with `scripts/make_inserts.py`.
3. Upload `config/sources.json` to `/Volumes/healthcare/ops/config/`.
4. Run `01_bronze`, `02_silver`, `03_gold` in order, or wire them as a three-task job with a `catalog` job parameter.
5. Run `04_governance.sql` once.
6. To see the incremental load work, add files to the landing folders and rows to Azure SQL, rerun the job, and check the monitoring query.

## Lessons learned building this

These came from real failures during the build, which taught more than the parts that worked:

1. Azure SQL over JDBC rejects usernames containing `@` because the gateway parses everything after it as a server routing hint. The connection fails as a network error, not a login error, which makes it slow to diagnose. Fix: a clean SQL user.
2. Auto Loader inferred the FHIR `entry` array as a plain string. Rather than fight inference in bronze, silver parses it with an explicit schema. Bronze stays raw, silver owns parsing.
3. FHIR resource ids are unique per resource type, not globally. Deduplicating on id alone collapsed 63,000 rows to 93. The key needed to be `resource_type` plus `resource_id`.
4. Delta streams require append-only sources. The bronze table maintained by watermark MERGE cannot be streamed, so its silver hop is a batch MERGE. Mechanism matched to the source.

## Known simplifications

- Watermark ingestion catches inserts and updates but not hard deletes; production would use CDC or soft-delete flags.
- The FHIR flatten extracts two fields to demonstrate the pattern; extending it is a one-function change.
- Error handling isolates per-source failures and logs them to `run_log`, then fails the task so job alerting fires. Production would add retries, data quality expectations with quarantine, and Auto Loader's `badRecordsPath` for unparseable files.
