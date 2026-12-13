# Next steps (short horizon)

Open items collected from `daily.md` (local) and the Databricks `daily.md` as of 2026-12-13. Each item is small enough to start today.
Long-term direction is in the [roadmap](../08-roadmap/ROADMAP.md). Strike items out here when done and note the date.

Sizes: S under 30 min, M a few hours, L a day or more.

## A. Do first (blocking or risky)

| # | Item | Size | Where |
|---|---|---|---|
| 1 | Commit what exists only in the working tree: landing compaction, manifest, load-date layout, `make stage`, `pg-maintenance.ps1` guards. A fix that is not committed does not exist | S | local |
| 2 | Merge PR #55 to `main` (landing writer, `customer_email` dedup, cores cap) | S | local |
| 3 | Check `max_active_runs` on `nexomart_seeder_dag`: runs take 11-14 min on a 10 min schedule (worst tick estimated about 5 min after the chain change, measured with fixed maxima only) | S | local |
| 4 | Check the `compact_landing` task at the end of `nexomart_ingestion_dag` runs after manual runs (folders with 2-9 parts grew 4,013 to 4,031) | S | local |
| 5 | Open the PR for `feat/buyer` (rebased branch needs `git push --force-with-lease origin feat/buyer`) and run `DEV_BUYER_ORCHESTRATOR` | M | Databricks |

## B. Verify (built but not proven)

- Run `person.seller` bronze, silver, gold on real data; full test run including `test_seller_gold.py` (expected 33 passing).
- Confirm the customer DAG finished its email silver with the dedup.
- Scan other tables for old landing files with DOUBLE ids (only employee was fixed); non-integer all-NULL columns still land as the null type.
- Check whether the employee bronze appends the same rows on every run (it reads the whole landing, not the manifest).
- Manifest read path with real manifests and `--runtime-conf` end to end on Bronze.

## C. Build next

| # | Item | Size |
|---|---|---|
| 1 | Backfill the `ordereventlog` trail for old orders (the old `sales_eventlog.py` becomes the backfill); about half of old orders are still open or partial | M |
| 2 | Sales medallion, so the events are read downstream (gold would use `collect_list(struct)` per order) | L |
| 3 | Silver quarantine and correction prototype on `marketing`: Great Expectations, `dq_*` columns, `auto_fix` versus `flag_only` | L |
| 4 | Databricks `enriched` layer: first `trusted` to `enriched` factory for customer, and the engine decision (imperative jobs or Lakeflow Declarative Pipelines) | L |
| 5 | Databricks data quality checks at runtime using the existing table and column validators, plus a Delta MERGE idempotency test with a real table | M |

More Databricks items: apply the tags taxonomy through a job, incremental landing to raw, `bundle plan` and `terraform plan` in CI.

## D. Cleanup debt

- `IncrementalReader`: remove the commented block; `FillNullValues` list in Silver customer has a duplicate and a column with a trailing space (`"social_buying_contact_name "`); empty docstring.
- `ingestion_common.py` docstring still says `product.productcategory` has no audit columns.
- `build_reader(...)` factory to replace the repeated `IncrementalReader(LoggingReader(ParquetLandingReader()))` in the 5 Bronze jobs.
- Drop `schemas=` in `silver/customer.py` if the inference is brought back for small batches.
- Gold branch of the other person entrypoints is still `else: result = None`; `cluster_by` of country_region silver is not the merge key.
- `ColumnValidator` should warn or fail on a missing column; `B008` from Ruff on `ColumnValidator()` as a default argument.
- The test data left in the database (about 100k orders, 485k events, 50k purchase headers) from the 2026-12-13 timing run.
- Remove legacy Iceberg (`iceberglake` and `minio` Trino catalogs, JAR, bucket, `common/iceberg.py`) and archive the `advworks` DAGs.

## E. Decisions waiting for you

- Ingestion cadence versus file size: landing files are a few MB, the target is 64 MB (lower cadence or a size/age gate).
- Scope of the first `run_config.py` version if it is extended beyond `person_customer_app.py`.
- Databricks: end of the old prod and `.databricks/bundle/prod.old-account`; prd landing location; remote Terraform backend.
- Post-Gold path: Trino to Postgres to Power BI, or Power BI direct on Gold.
