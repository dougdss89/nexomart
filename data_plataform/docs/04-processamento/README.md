# Processing (Spark and Databricks)

How data moves from the OLTP database to the lake and through the medallion layers, on both engines.
Details of the ingestion itself: [INGESTION_INCREMENTAL.md](INGESTION_INCREMENTAL.md).

## 1. Two implementations of the same idea

| | Local (`data_plataform/spark/src`) | Databricks (`dev_platform/src/dev_platform`) |
|---|---|---|
| Source | Postgres `nexomarket_db`, 7 schemas, 31 tables | AdventureWorks landing volume (Parquet) |
| Layers | landing, Bronze, Silver, Gold (Delta, Hive Metastore, MinIO) | landing, `raw`, `trusted`, `enriched` (Delta, Unity Catalog, serverless) |
| Engine | Spark 4.1.1, Delta 4.1.0, 3 workers of 4 cores | Serverless jobs, Python wheel via `python_wheel_task` |
| Orchestration | Airflow (Celery), `SparkDriverSubmitOperator` | Lakeflow jobs and a `<domain>_orchestrator` job |
| SQL access | Trino 483 | Databricks SQL, Genie Space per domain |
| ANSI | Off (chaos data makes casts fail) | On (Spark 4 and serverless default): use `try_cast`, `try_element_at` |

Layer naming map: Bronze = raw (audit metadata only), Silver = trusted (types, normalisation, dedup, MERGE), Gold = enriched (business aggregates).

## 2. Code pattern (shared by both)

- `Reader` (Strategy): `ParquetLandingReader`, `DeltaTableReader` behind `BaseReader`; `IncrementalReader` is a decorator that reads the target's max
  `COALESCE(updated_at, created_at)` and returns only newer rows.
- `Transformer`: one small class per step with `transform(df)`; `CompositeTransformer` chains them; `Logging*` decorators wrap each one.
  Generic transformers are separate from domain rules (`domains/<domain>/rules`). A rule that depends on another has an order (territory before country).
- `Writer`: `TableWriter` / `DeltaTableWriter` (append) and `DeltaMergeWriter` (MERGE with merge keys, duplicate-key validator, liquid clustering).
- A factory per layer transition builds the pipeline. Entrypoints are thin and wired to Airflow (`layer_task`) or to `python_wheel_task`.

## 3. Local medallion: state at 2026-12-13

| Domain | Bronze | Silver | Gold | Notes |
|---|---|---|---|---|
| person.customer (+ email) | done | done | done | First run: Bronze 30 min, Silver 7 min, Gold 3 min |
| person.countryregion, stateprovince | done | done | none | |
| person.seller | written | written | `seller_profile` written | Not run end to end on real data at the time |
| humanresources department, jobrole, employee | done | done | `employee_profile` (9 rules) | DAG green on 2026-12-12 |
| sales, purchasing, warehouse, marketing, product | not started | | | `sales.ordereventlog` has no consumer yet |

Gold rules are checked against measured data (thresholds for seller risk were measured, not guessed). Quarantine and correction of chaos data in Silver
(Great Expectations plus a quarantine table) is designed, not built: [roadmap](../08-roadmap/ROADMAP.md).

## 4. Landing and ingestion (how the lake is fed)

- Incremental extraction by watermark with a named server-side cursor; landing Parquet in `s3a://landing/<schema>/<table>/<load_date>/`.
- `ingestion_control.landing_runs` records files per run in the same transaction as the watermark; the Bronze reader loads only unconsumed files and falls
  back to the glob when the manifest cannot prove completeness.
- Compactor `compact_landing.py`: `part` to `compact` to `base`, 48 h grace window (equal to `LANDING_GRACE_HOURS` in `manifest.py`), `--workers 2` on the HDD.
  Backlog drain finished 2026-12-10: 8.68M objects merged into 30,265 files.
- Landing types are pinned by the reader (`schema_overrides`) and by the writer (nullable `Int64`), because pandas types columns per chunk.

## 5. Spark runtime

- `spark.sql.ansi.enabled=false` locally. Delta options like `optimizeWrite` go through `spark_conf`, not `options`.
- Runtime configuration without editing `spark-defaults.conf`: `--runtime-conf` and `common/run_config.py`; launch-time resources
  (executor, cores, driver memory) must be passed as `conf=` on the operator.
- Heavy Spark jobs are heavy on purpose: they are material for tuning practice, do not optimise them proactively.
- Tests: `tests/spark_silver/` run with `uv run --no-project --with pyspark==4.1.1 --with delta-spark==4.1.0 --with pytest ...`
  (the root `.venv` still has pyspark 3.5.8).

## 6. Databricks pipeline state

Domains done: customer, salesperson (humanresources), buyer (code written, PR not opened when last logged), countryregion and stateprovince (jobs exist).
Every domain follows the same recipe: landing to raw, raw to trusted, seed job, orchestrator.

- Raw is append-only and rereads the landing; trusted must deduplicate before MERGE.
- Seed jobs are sporadic by design (each run draws whether to load, default 50%, and writes 1 to 3 rows) and ship `PAUSED`.
- Tests: 49 passing at the buyer commit (unit, schema contract, composition with fake reader and writer). Integration test with a real Delta table is missing.
- Not started: `enriched` layer, runtime data quality checks, incremental landing to raw (currently a full reread), Unity Catalog tags job (`apply-tags` exists).

See also: Genie Space as code (`conf/genie/`, `scripts/deploy_genie_space.py`) for `advworks_dev.trusted.customer`.
