# Daily log: NexoMart data platform

Engineering journal for the project, grouped by day. Where a day has no single
story, entries are grouped by PR or branch instead.

Sources: `git log`, `docs/INCIDENTS.md`, and
the working notes kept across sessions. Dates before 2026-01 come from commit
dates and messages only, so they carry less detail.

Last updated: 2027-01-01. Branch: `devbranch`.

Legend: **Done** = shipped or verified live. **Mistake** = something that went
wrong. **Lesson** = what to do differently. **Open** = not finished.

---

## 1. Architecture at a glance

```
dbapi (FastAPI, 3 layers)  ->  Postgres 'nexomarket_db' (7 schemas, partitioned, 45d retention)
        ^                              |
        | seeders (argparse CLI)       | incremental ingestion (watermark, named cursor)
        |                              v
Airflow (Celery) DAGs  ------>  MinIO 'landing' (Parquet, partitioned by date)
 - nexomart_seeder_dag                 |
 - nexomart_mutator_dag                | Spark 4.1.1 + Delta 4.1.0
 - ingestion / streaming DAGs          v
                                Bronze -> Silver -> Gold (Delta, Hive Metastore)
                                               |
                              Spark Thrift Server (planned) -> Power BI
```

- **Network:** every container sits on the shared Docker network `hadoopcluster`.
- **Catalog:** Hive Metastore only. Unity Catalog OSS was removed on 2026-10-03.
- **Config:** one source of truth, `configs/secrets.env` (mirrored in
  `secrets.env.example`). No connection string is hardcoded in compose files.
- **Storage split:** Postgres lives on its own dedicated disk (L:), MinIO on
  another (F:), so one disk failure does not take down both.

---

## 2. Design patterns in use

| Area | Pattern | Where |
|---|---|---|
| API | Repository -> Service -> Router (3 layers), bulk insert, no for-loops | `dbapi/api/{repositories,services,routers}` |
| Models | `AuditMixin` on every table (`created_at`, `updated_at`, `is_active`, `row_guid`) | `dbapi/api/config/base.py` |
| Schemas | Pydantic mirrors the SQL model 1:1; `str` enums; `@model_validator(mode='after')` | `dbapi/api/schemas` |
| Seeders | argparse CLI with ranges; FKs read from the DB; chaos injection 5-10% | `dbapi/api/seeder` |
| Shared seeder code | `cli_common`, `mutator_common`, `quarantine` | `dbapi/api/utils` |
| Spark | Strategy on I/O: `BaseReader` (Parquet, Delta table) and `TableWriter` (append, merge) | `spark/src/common/{reader,writer}.py` |
| Spark | Decorator on Reader / Writer / Transformer (`Logging*`, `Incremental*`) | `spark/src/common` |
| Spark | Composite + Strategy: ordered list of small transformers | `spark/src/transformers` |
| Spark | Domain-rule modules (segment, type) kept apart from generic transformers | `spark/src/domains/<domain>/rules` |
| Delta writes | `DeltaMergeWriter` with merge keys + duplicate-key validator, liquid clustering | `spark/src/common/writer.py` |
| Ingestion | Watermark per table: `COALESCE(updated_at, created_at) > watermark` | `dbapi/api/seeder/ingestions` |
| Airflow | One `TaskGroup` per layer, thin `>>` edges that mirror real FKs | `airflow/dags/nexomat` |
| Guard rails | Sentinel file `.nexomart_real_disk` checked in container entrypoints | `postgres/`, `minio/` compose |
| Config | `${VAR}` in compose, `.template` + `envsubst` for Spark/Hive | `Makefile`, `configs/` |

---

## 3. Timeline

### 2023-09 to 2023-12: First iteration (AdventureWorks, Postgres, dbt)

- **Done:** built dimensions and facts on Postgres from AdventureWorks:
  production, purchasing, customer, supplier, transaction, invoices, orders.
- **Lesson:** most commits are single-dimension "checkpoint" commits. Small and
  frequent, but the messages say little. Later commits describe the change.

### 2024-03 to 2024-12: Facts, macros, raw layer, first Spark scripts

- **Done:** purchase fact, dbt templates and macros, a "training" repo, Hadoop
  files, extract scripts from AdventureWorks into a raw layer, dbt models and folders.
- **Lesson:** Hadoop as storage was dropped later in favour of MinIO.

### 2025-01 to 2025-07: Lakehouse on Spark, Airflow, MinIO

- **Done:** Iceberg table scripts, then raw DAG extraction, then migration of the
  job destination to MinIO (2025-02-14), then Dimension/Fact transformations
  (2025-02-15) and a first Silver layer (2025-03).
- **Done:** Silver DAGs with error logging (2025-04-23); first FastAPI skeleton
  (2025-07-12).
- **Mistake:** bounced between Iceberg and Delta for Bronze/Silver
  (2025-03-08/09 to Delta, 2025-04-06 back to Iceberg). The format was chosen by
  feel, not by a written decision.
- **Lesson:** write the format decision down once (it became the Delta-only
  medallion in 2026).

### 2026-01-25 to 2026-03-26: `dbapi` becomes the source of truth

- **Done:** schemas, models, `Base` optimisation, `warehouse` and `production`
  schemas (2026-02-21), `dbapi` service in compose (2026-03-10).
- **Done:** 3-layer stack (model, repository, service, seeder, router) for
  product, marketing, person, purchasing, humanresources, sales, warehouse
  (2026-03-19 to 2026-03-26).
- **Pattern:** every new area follows the same 5 steps in `CLAUDE.md`
  (model, schema, seeder, repo/service/router, CLI + Airflow).

### 2026-04-19: Chaos engineering framework

- **Done:** chaos injection for seeders (duplicates, dirty CPF/CNPJ/phones,
  outliers, fraud, phantom orders, warehouse anomalies) plus resource limits on
  containers. Catalogue in `dbapi/api/seeder/CHAOS_DOCUMENTATION.md`.
- **Lesson:** dirty data is intentional, so it has to be documented per table or
  nobody can tell a bug from a scenario.

### 2026-05-02 to 2026-05-11: Delta Lake and CI

- **Done:** migrated Iceberg to Delta, added README, SQLAlchemy index fixes,
  CI/CD pipelines and linting config.

### 2026-06-28: Stack bring-up day (many fixes, one PR-sized batch)

About 25 commits in one day, mostly startup failures found by running the full stack.

- **Done:** Hive Metastore added for the Trino Delta catalog; secrets and config
  templates; DataFlint on the Spark UI; Celery shared log folder; Redis password;
  Spark 3.5, Trino 482, Airflow 2.9; Gold layer moved Iceberg to Delta; dbt
  project initialised.
- **Mistakes (each one cost a rebuild):**
  - `nc` and `curl` do not exist in the Hive base image. Healthcheck switched to
    bash `/dev/tcp`, downloads to `wget`.
  - Postgres JDBC driver missing from the Hive image.
  - `unitycatalog-spark` and the Unity Catalog `0.4.0` image tag are not on
    Maven Central / Docker Hub.
  - `pynessie` and `pyiceberg` pulled the `hll` C extension, which failed to
    build. Fixed by `gcc` in the dbapi image and removing the packages.
  - Airflow `requirements.txt` hit `ResolutionTooDeep` (200k pip rounds).
    Fixed by cutting to a minimal set and removing the `cncf` extras (grpcio conflict).
- **Lesson:** keep Airflow requirements minimal; run heavy libraries in an
  isolated venv. Check that an image tag exists before pinning it.

### 2026-07-10 to 2026-07-24: Reorganisation

- **Done:** config and docs reorganised, chaos seeders, Spark ETL layers updated
  (2026-07-10); readability refactor (2026-07-24).

### 2026-07-12: Incident, `dim_customer` silently never written

Full postmortem in `docs/INCIDENTS.md`.

- **Symptom:** Airflow green, but `iceberglake.silver.dim_customer` did not exist.
- **Causes (3, stacked):** only 1 Spark worker instead of 3; hardcoded
  `spark.executor.memory=12g` on an 8g worker (could never schedule); Iceberg
  vectorised Parquet reader SIGSEGV, and the script swallowed the exception and
  exited 0.
- **Fix:** disable vectorisation as a table property; `exit(1)` on failure in all
  21 silver scripts; entrypoint checks `main()` result.
- **Lesson:** a green DAG proves nothing. Scripts must fail loudly with a
  non-zero exit code. Never hardcode memory that overrides `spark-defaults.conf`.
- **Open:** the other 20 dimension/fact DAGs were not re-run to check for the same hidden failure.

### 2026-08-09: Repo translated to English, study planner

- **Done:** docs and comments translated; `STUDY_PLANNER.md` and content strategy
  added. Content strategy file renamed to `docs/CONTENT_STRATEGY.md`.
- **Mistake:** an earlier content-strategy file was never saved to disk, so the
  work lived only in notes. Check the file exists before trusting a summary of it.

### 2026-08-08 to 2026-08-09: Seeders standardised + `nexomart_seeder_dag`

- **Done:** all 33 seeders got the same CLI (`--count`, `--min/max-count`,
  `--chaos-rate`); one DAG with 4 TaskGroups (master_data, dimensions, facts,
  derived) and 31 tasks.
- **Mistakes found only at real volume (not with `--count 2`):**
  - Formatted CNPJ (18 chars) overflowed `varchar(15)`.
  - asyncpg limit of 32,767 parameters per statement: batch size lowered
    10k to 1k, and all fan-out seeders moved to `insert_in_batches()`.
  - SCD2 vendor reused the same PK for history and current rows.
  - Transfer source and target location could be the same.
  - Chaos code produced values the database rejects (fake `employee_id` FK,
    `event_date` in the future, 1535-dim and NaN pgvector vectors). One failed row
    killed the whole batch.
- **Lesson:** a chaos anomaly must stay valid for the database. Keep the signal
  inside a value the schema accepts (null plus a flag in metadata, or a real FK).
- **Lesson:** test with realistic volume early. Small `--count` runs hide most bugs.
- **Pattern:** the DAG runs seeders in an isolated venv (`uv run --project`)
  because Airflow pins SQLAlchemy 1.4 and the seeders use 2.x async. `PYTHONPATH`
  must not include `configurations/`, because its `api` package shadows `dbapi/api`.

### 2026-08-17: First real DAG run, database mismatch, lost tuning

- **Done:** `nexomat_seeder_dag` ran end to end and finished `success`.
- **Mistake:** `postgres/init` created `dougstore` but the app expected
  `nexomarket_db`. Fixed the init script; `create_tables.py` now reads
  `settings.DATABASE_URL`.
- **Mistake:** Postgres tuning (GUCs) and table partitioning had been applied live
  and were lost when the container was recreated.
- **Fix:** GUCs moved into the compose `command:` driven by `PG_*` variables in
  `secrets.env`; partitioning saved as migrations `configs/postgresql/migrations/00{1..5}`.
- **Lesson:** anything applied by hand to a running container is gone on the next
  recreate. Put it in versioned config.
- **Risk accepted on purpose:** `fsync=off` and `full_page_writes=off`, because
  data is synthetic. Never copy these settings to real data.

### 2026-08-25: `create_tables.py` undid partitioning

- **Mistake:** re-running `create_tables.py` rebuilt plain tables, so the 5
  partitioned tables went back to unpartitioned. `create_all` cannot express partitioning.
- **Lesson:** after `create_tables.py`, re-run the partition migrations. Check
  `pg_class.relkind` before assuming partitioning is active.
- **Gotcha:** `POSTGREIP=pgprojeto` resolves only inside the Docker network, so the
  script must run via `docker exec dbapi`.

### 2026-08-28: Landing-zone ingestion validated on all 7 schemas

About 40M rows landed in MinIO. Three real bugs found against real data:

1. `uuid.UUID` objects broke pyarrow. Fixed by stringifying.
2. **OOM in `airflow_worker`:** `pandas.read_sql_query(chunksize=...)` does not
   stream with a plain psycopg2 cursor. Fixed with a **named (server-side)
   cursor**; memory stayed flat at 1.2-1.5 GB.
3. Heterogeneous JSONB (real dicts mixed with a malformed string from chaos)
   broke pyarrow. Fixed by normalising per value, not per column sample.

- **Lesson:** a named cursor exposes `.description` only after the first
  `fetchmany()`.

### 2026-09-01 to 2026-10-01: Docker Desktop will not start

- **Symptom:** `docker_data.vhdx` locked, then the engine never answered.
- **Mistake:** `wsl --terminate docker-desktop` on a slow engine wedged the whole
  WSL service. Several Docker Desktop restarts piled up stale processes.
- **Root cause (found only on 2026-10-01):** the USB external disk on F: was
  failing writes (Ntfs Event 141, delayed write failed). It was never a Docker or WSL bug.
- **Lesson:** check the Windows System log and disk health before spending hours
  on process-kill loops. Stop launching Docker against a failing disk.

### 2026-09-02 to 2026-09-14: Mounts, incremental ingestion, mutator DAG

- **Done:** scheduled task that auto-mounts the Postgres disk at logon
  (2026-09-02).
- **Done (2026-09-04):** watermark-based incremental ingestion, Postgres
  partitioning re-applied, MinIO client hang fixed.
- **Mistakes in `nexomart_mutator_dag` (2026-09-04):** missing FK imports, unsafe
  bulk delete, and hard-deletes on fan-out parents (customer, purchaseorderheader)
  that silently orphaned child rows. Details in `docs/MUTATOR_DAG_FIXES.md`.
- **Done (2026-09-05):** removed an unnecessary serialisation edge between three
  DAG tasks; moved `SEEDER_ROOT` and `UV_PROJECT` out of the DAG files into config;
  added Chile, Peru and Italy to the customer country pool.
- **Done (2026-09-14):** removed a hardcoded absolute host path from the
  airflow-worker compose.
- **Lesson:** never hard-delete a parent that has fan-out children.

### 2026-10-02 to 2026-10-03: Disk retention and Unity Catalog removal

- **Done:** 45-day partition retention (`configs/postgresql/retention.sql`) and a
  nightly Windows maintenance task at 21:00 (`pg-maintenance.ps1`): retention,
  `fstrim`, stop Postgres, unmount, `Optimize-VHD`, remount.
- **Result:** 381 GB freed from Postgres tables; the VHD shrank from 601 GB to
  425 GB (176 GB reclaimed).
- **Cause of the bloat:** one marketing table had about 276M rows per month,
  roughly 800x normal, from heavy seeding.
- **Done:** composite PK `(id, created_at)` for `purchaseorderaudit/detail`
  so they can be range-partitioned; ingestion buffers rows per date before flush.
- **Done (2026-10-03):** Unity Catalog OSS removed. Nothing really depended on
  it; the catalog is the Hive Metastore. Databricks' managed Unity Catalog is
  the planned replacement for study.
- **Lesson:** retention is safe only because ingestion never reads backwards
  past the watermark. The two features depend on each other.
- **Lesson:** a dynamic VHDX shrinks only with offline compaction. Retention alone just stops growth.
- **Gotcha:** the maintenance script runs on PowerShell 5.1 and 7. In 5.1,
  `ErrorActionPreference=Stop` turns any stderr from a native command into a fatal error.

### 2026-10-03 to 2026-10-05: Silent `initdb` incident (two times)

- **Symptom:** Postgres started with the data disk unmounted, ran `initdb` on an
  empty directory, and the real disk was mounted over it later. `nexomart` tables
  and Airflow history seemed gone. The real 140 GB of data was intact but hidden.
- **Recovery:** stop and remove the container, confirm the disk is mounted, recreate.
- **Mistake:** the first guard (named bind-volume) failed to stop it the second
  time, because an empty `pgdata` directory was left on the WSL root filesystem.
- **Fix (2026-10-05, commit `45719fd`):** sentinel file `.nexomart_real_disk`
  checked in the container entrypoint. If it is missing, the container refuses to start.
- **Lesson:** guards in `make` targets do not protect `docker compose up`. A guard
  must live where the container starts. Test the failure case, not only the happy path.

### 2026-10-05 to 2026-10-06: Streaming DAG, history spread, translation

- **Done:** streaming DAG and ingestion backfill mode; `start-dev` target;
  Postgres recreated after nightly compaction.
- **Done (2026-10-06):** dimension `created_at` spread uniformly over 2020 to now
  (`stamp_dimension_history`), so the lake has deep history. `updated_at = now()`
  is mandatory, or incremental ingestion would never pick the row up. Facts and
  `purchaseorderdetail/audit` are excluded (`_NO_BACKDATE_TABLES`).
- **Done:** one-time migration re-dated and re-landed 33.8M rows. MinIO memory
  raised 4g to 8g.
- **Mistake / side effect:** the re-land created about 69k small files in MinIO
  (about 2,100 daily partitions per big dimension).
- **Done:** two code-review fixes (`audit_trail` index key, seeder/ingestion
  race); remaining Portuguese comments and docs translated to English.
- **Done:** `KeepAliveWSL` scheduled task stops the recurring console popup.
- **Lesson:** a detached process (`setsid sleep infinity`) does not survive in
  WSL. Only a live foreground `wsl.exe` session keeps the VM awake.

### 2026-10-11 and 2026-10-25: Bind-mount staging for late-attached disks

- **Symptom:** `no such file or directory` on `docker-desktop-bind-mounts/<distro>/<hash>`
  after a disk is remounted. Restarting Docker Desktop does not help.
- **Fix:** `make stage` (`stage-minio-f` + `stage-postgres`); `init`, `start`
  and `start-dev` depend on it. The path hash is `sha256(source_path)`.
- **Mistake:** the 2026-10-11 fix was never committed, so it was lost and the same
  failure came back on 2026-10-25. It was re-applied that day, and it is still not committed.
- **Lesson:** a fix that is not committed does not exist.

### 2026-10-25: Stale disk attach after maintenance

- **Symptom:** remount failed with "Operation not permitted" after the nightly job.
- **Fix:** `wsl --shutdown`. Four guards added to `pg-maintenance.ps1`: abort
  compaction if the disk is still mounted, do not recreate Postgres if remount fails,
  do not log "done OK" after a failure, log the mount task to a file. Not committed.
- **Lesson:** identify the disk by ext4 UUID (`f1977b24...`), never by `sdX`.
  Device names change on each attach; nearly mounted the Docker data disk by mistake.
- **Lesson:** a Windows task run through `conhost --headless` always reports exit 0, so "Last Result 0" proves nothing.

### 2026-10-18 and 2026-10-24: Spark scripts cleanup

- **Done:** better logging and error handling in Spark job scripts (two commits).

### 2026-10-25 to 2026-11-02: Spark `src/` framework (Bronze and Silver building blocks)

- **Done (2026-10-25):** partitioning support in Delta writes, column validation,
  JSON parsing transformer.
- **Done (2026-11-01):** transformers `EmailFlag`, `FillNullValues`, `Flatten`,
  `NormalizeMaritalStatus`, `NormalizeToFloat`, `NormalizeToTimestamp`,
  `NormalizeString`; `ParseJsonTransformer` refactored; an unused string
  transformer deleted.
- **Done (2026-11-02):** new transformers for size extraction, name splitting and
  tax handling; stricter column validation; seeder DAG schedule updated.
- **Pattern:** every step is a small class with one `transform(df)` method.
  `CompositeTransformer` chains them; `LoggingTransformer` wraps each one.

### 2026-11-02: Requirements for marketplace and NexoBank

- **Open (requirements only, nothing coded):** seller marketplace plus a
  financial arm (payments, ledger, credit, investments). Feedback loops close
  through state in the database and reverse ETL, not circular calls. High-volume
  derived facts (daily yield, interest) are computed in Spark, not in seeders.

### 2026-11-03: README and dead-code cleanup

- **Done:** README rewritten for NexoMart (Delta-only medallion, current pipeline
  state, release checklist); dead Iceberg helper removed from `delta.py`.

### PR #41: `feat/person_bronze_transform` (merged 2026-11-04)

- **Done:** `IncrementalReader` plus Bronze ingestion functions for customer,
  customer_email, seller, stateprovince and countryregion; old `raw_customer.py` removed.
- **Pattern:** `IncrementalReader` is a decorator. It reads the target layer's
  max `COALESCE(updated_at, created_at)` and returns only newer rows. First run
  (missing target) returns everything.
- **Lesson:** tables without both timestamp columns are returned whole, so they can duplicate on re-runs.

### PR #43: `chore/spark-4.1-delta` (merged 2026-11-16)

- **Done:** Spark 3.5.8 to **4.1.1**, Delta **4.1.0**, hadoop-aws 3.4.2 with
  AWS SDK v2, Trino pinned to **483** (was `latest`). Verified live: S3A to MinIO,
  Delta append and MERGE through the Hive Metastore, Trino reads the tables, and
  the Bronze jobs for countryregion and stateprovince ran.
- **Decisions that are not obvious from the code:**
  - `spark.sql.ansi.enabled=false`: Spark 4 turns ANSI on by default, and chaos
    data makes casts fail. Moving to `try_cast` is future work.
  - All jars are baked into `$SPARK_HOME/jars` in both images (Spark and Airflow),
    and the versions must match. Through Ivy, the 640 MB SDK bundle was re-sent on
    every app, and Iceberg landed in a different classloader than DataFlint.
  - DataFlint needs the `spark4` artifact; its instrumentation stays off because
    it breaks codegen (Janino error).
  - `spark.jars.ivy` removed: a shared volume mixed uid 1000 and 50000 and caused
    "Permission denied".
  - Airflow image pins `pyspark==4.1.1` and `delta-spark==4.1.0 --no-deps`.
- **Rollback:** image tags `sparkairflow:spark-3.5.8` and `airflow-airflow-*:pre-spark4`.
- **Gotcha:** never run `pkill -f` or `pgrep -f` with a pattern that appears in your
  own shell command line; it matches and kills the shell.

### 2026-11-16 (commit `971b730`): Customer metrics from a latent engagement level

- **Done:** purchase metrics (total purchased, income range) are now derived from
  one hidden engagement level per customer, instead of independent random numbers.
  New `migrate_customer_metrics.py` backfills existing rows.
- **Why:** independent random columns make segmentation meaningless; a shared
  latent variable gives correlated, realistic features.

### 2026-11-16 to 2026-11-18: Branch `feat/person_silver` (no PR yet)

- **Done (`c93c789`, WIP):** Silver `customer` job (`KeepLatestTransformer`,
  `ParseJson`, `Flatten`, `NormalizeGender`, `NormalizeMaritalStatus`,
  `NormalizeToTimestamp`, `NormalizeToDecimal`, `FillNullValues`) with
  `DeltaMergeWriter` on `customer_id`, `cluster_by` and a duplicate-key validator.
  `tofloat.py` renamed to `toDecimal.py`; `taxcolumns.py` moved up a level.
- **Done (`7303c0f`, 2026-11-18):** Gold `customer`; `customersegment` rules
  rewritten with new thresholds and null handling; `customertype` simplified.
- **Open:**
  - `IncrementalReader` still contains a commented-out block of old filter code.
  - `FillNullValues` list in Silver `customer` has a duplicate entry and a column
    name with a trailing space (`"social_buying_contact_name "`).
  - The Silver `customer` docstring is empty.
  - Quarantine and correction of chaos data in Silver is designed but not built
    (see section 5).

### 2026-11-20: Slow Bronze `person.customer` run and runtime-config design (nothing edited)

- **Diagnosis (app `app-20261120115821-0000`, `person_customer_bronze`):**
  - Only 2 of 3 workers busy: `spark.cores.max=8` with `spark.executor.cores=4`
    caps an app at 2 executors. Raising `spark.cores.max` to 12 uses all three.
    (The file read in this session showed `cores.max 16` / `executor.cores 5`;
    recheck which value the running app actually had.)
  - Memory looks unused because the master shows reserved, not used, memory;
    the stage only lists and reads, with no cache, shuffle or join.
  - Stage 0: 2,511 tasks, 0 bytes read, 2-3 ms CPU per task, 48-160 s duration.
    Thread dump shows S3A `ObjectListingIterator.next`, so the time is MinIO
    directory listing (one task per daily folder, ~2,471 folders), not small-file reads.
  - Not measured: why one listing takes ~90 s (MinIO CPU was ~2%).
- **Confirmed in code:** `ParquetLandingReader` globs `.../{table}/*/`
  (`reader.py:40`) and `IncrementalReader` filters by date afterwards
  (`incremental_reader.py:37`), so every run re-lists every daily folder even
  when only one day is new. First load is already full (no target table).
  `coalesce` on read would not help; filtering by `created_at` partition would
  lose updates to old rows.
- **Design (not implemented): file manifest.**
  - `ingest_table` in `ingestion_common.py` collects the paths it writes (`flush`,
    line ~364) and the max `COALESCE(updated_at, created_at)` seen, then writes
    `nexomart/_manifests/<schema>/<table>/<run_ts>.json` before `set_watermark`.
  - `IncrementalReader` computes `last` from the Bronze table first, reads the
    manifest dir (one listing), selects manifests with `max_stamp > last`, and
    reads only those Parquet paths. Falls back to the glob when there is no
    manifest (first load, tables without audit columns).
  - Gotchas: Bronze stamp may be a timestamp or an int in ns, so convert the
    manifest stamp through the same branch; explicit paths still cost one
    `getFileStatus` per file; a crash between manifest and watermark duplicates
    rows (same risk as the existing duplicate parts). Estimate: ~2 h.
- **Design (not implemented): runtime config for Spark, Delta, read and write.**
  - New `spark/src/common/run_config.py` with a `RunConfig` (spark / read / write
    dicts), repeatable flags `--conf`, `--read-option`, `--write-option`, optional
    `--conf-file` (JSON profile), and `build_session()` that rejects launch-only
    keys (`spark.driver.memory`, `spark.jars.packages`, ...) with a message to use
    `SparkSubmitOperator(conf=...)`.
  - Precedence: `spark-defaults.conf` < conf file < flags.
  - `person_customer_app.py` builds the session from it and passes `cfg` to the
    three jobs, which feed `ParquetLandingReader(options=cfg.read)` and
    `DeltaTableWriter(options=cfg.write)`.
  - `DeltaMergeWriter` currently applies its `options` through `spark.conf.set`
    (`writer.py:101`) while `DeltaTableWriter` uses them as writer options; the
    design separates the two.
- **Pending decisions:** scope of the first version (recommended: only
  `person_customer_app.py`) and whether to keep `--conf-file`.
- **Next action:** reply "aplica" with those two choices to write
  `run_config.py` and adjust the entrypoint and the three jobs. The manifest
  work starts only after that.

### 2026-11-22: Reader naming and pattern clarification (`BaseReader`)

- **Question:** whether having `ParquetLandingReader` and `DeltaTableReader` in
  `reader.py` breaks a pattern. Answer: no. It is Strategy (one interface, several
  interchangeable implementations), not Singleton. The writer side mirrors it
  (`TableWriter` -> `DeltaTableWriter` / `DeltaMergeWriter`); the asymmetry is
  natural because inputs vary (Parquet in Bronze, Delta in Silver and Gold) while
  output is always Delta. `BaseTransformer` stays as is: it only maps a DataFrame
  to a DataFrame, so it needs no read/write split.
- **Done:** renamed the interface `LandingReader` -> `BaseReader`
  (`reader.py`, `incremental_reader.py`; 9 lines). Matches `BaseTransformer`, and
  the old name was misleading for `DeltaTableReader`, which does not read the
  landing. `ParquetLandingReader` keeps its name. Jobs needed no change.
- **Verified:** both files parse and no `.py` references `LandingReader` anymore.
  No Spark job was run. Not committed.
- **Not done (optional):** a `build_reader(...)` factory to replace the line
  `IncrementalReader(LoggingReader(ParquetLandingReader()))` repeated in the 5
  Bronze jobs; the unused `catalog` parameter in both readers is still there.

### 2026-11-28: Root cause of the slow Bronze read found; landing compaction built

- **Root cause (measured):** MinIO's disk is spinning (HDD) and every object is a
  3-level directory tree (`part-*.parquet/<uuid>/part.1`). Walking one cold day
  folder (~250 objects) took 19-27 s; the same folder warm took 0.06 s. The
  11-20 Spark listing stage was seek-bound, not CPU or network. More cores would
  not help on an HDD (more concurrent readers).
- **Why so many objects:** each ingestion run writes one part per day folder it
  touches, and dimension `created_at` is spread over 2020->now, so a run touches
  nearly every folder. `person.customer`: 2,514 day folders, ~190-250 parts each
  (~6 MB per day). Nothing in the old code ever merged them.
- **Decision (user):** keep the landing partitioned by day (month partitioning
  would cut the fan-out ~30x but changes the layout streaming studies read).
  MinIO cannot move to SSD for now because the SSD holds Postgres.
- **Built (not committed):**
  - `ingestion_common.py`: `ingestion_control.landing_parts` (parts per
    schema/table/day folder) and `record_parts()`, called from `flush()`.
  - `dbapi/api/seeder/ingestions/compact_landing.py`: merges a day folder's small
    parts into one `compact-<run_ts>-NNNNN.parquet` (no dedup, schema promotion for
    all-null/missing columns, 128 MB cap per group, new file written and its size
    checked before the parts are deleted, folder count marked unknown on failure).
    Flags: `--min-parts` (10), `--max-seconds` (600, 0 = unlimited), `--tables`,
    `--schemas`, `--dry-run`, `--prefix` (tests).
  - `nexomart_ingestion_dag.py`: task `compact_landing` after `end_ingestion`, params
    `compaction_max_seconds` / `compaction_min_parts`.
- **Verified:** scratch-prefix test (12 parts incl. an all-null and a missing column
  -> 1 file, 60/60 rows, counters right, 2nd run no-op, test data removed); real
  `person.customer` runs merged 2020-01-01..2020-01-08 (~190-230 parts -> 1 each,
  row counts matched, 0 failures); DAG imports with the new task; ruff clean.
- **Measured cost:** ~13-23 s per backlog folder, so `person.customer` alone is
  ~12-14 h of one-time drain (other tables not measured). Registering a table's day
  folders is one listing, ~100 s cold, once per table.
- **Open:**
  - Drain the backlog with `--max-seconds 0` in a window where the PC stays on.
    The DAG's 600 s budget only chips away at it, and until then each seeder cycle
    is ~10 min longer.
  - Do not run a Bronze read of a table while it is being compacted.
  - Re-time the Bronze `person.customer` read after the drain; the manifest idea
    (11-20 entry) is on hold until then.
  - The `run_config.py` work is still waiting for the two answers in the 11-20 entry.
  - Stale docstring: `ingestion_common.py` still says `product.productcategory` has
    no audit columns; it now inherits `AuditMixin` (all 31 tables have them).

### 2026-11-28 (later): Root-cause redesign on branch `feat/landing-compaction-manifest`

- **Evaluation of all 31 tables** (3 sampled day folders each): ~9.3M objects in the
  landing (estimate; `sales`/`warehouse` folder counts assumed ~2,500). Parts are tiny
  (6-40 KB), 6 fact tables are ~74% of the objects (`marketing.dailyperformance` 2.8M,
  `sales.salesorder` ~1.3M, `purchaseorderheader` ~1.25M, `transactionhistory` ~1.2M).
  Hot tables get ~20 runs/day, so the landing grows by roughly 300-500k objects/day
  (estimate). A serial drain of the backlog is ~10 days; a backfill would recreate the
  same fan-out (360 flushes x 2,524 folders for `dailyperformance`).
- **Decision:** remove the cause, not just the symptom. Keep day folders (user's choice).
- **Built (not committed, branch above):**
  1. **Manifest / control table.** `ingest_table` writes `ingestion_control.landing_runs`
     (files written, `from_wm`/`to_wm` window, max stamp) in the same transaction as the
     watermark (`finish_run`). Empty runs are recorded too, so consecutive runs chain.
  2. **Ordered bulk extraction.** First loads and backfills (watermark at EPOCH) read
     `ORDER BY` the partition date (`INGEST_ORDERED=auto|always|never`), so a day folder
     is written once instead of once per flush.
  3. **Tiered compactor** (`compact_landing.py`, rewritten): `part-*` -> `compact-*` ->
     `base-*`, 48 h grace window, `--workers`, recovery journal for interrupted deletes,
     advisory lock, manifest pruning. New DAG params `compaction_fold_after` and
     `compaction_grace_hours`.
  4. **Manifest read in Spark.** `IncrementalReader` asks `manifest.unconsumed_paths()`
     (JDBC to Postgres) for the files written after the target's last stamp and loads only
     those; it falls back to the full glob when the manifest cannot prove it is complete.
- **Verified:**
  - Ordered vs unordered bulk load of `marketing.marketingcampaign` (71k rows, scratch
    prefix): 2,512 objects in 261 s vs 9,939 objects in 974 s (2,509 day folders).
  - Compactor scenarios on a scratch prefix, all rows preserved: straight-to-base,
    base + compact, compact + fold, young parts left alone, interrupted delete recovered
    from the journal, 3 workers.
  - Spark (driver in the Airflow worker, cluster at `spark-master`): first load = 5 files
    by glob; incremental = only the 3 files of the 2 unread runs, no listing; up to date =
    0 rows; stale manifest (grace) and broken chain both fall back to the glob.
- **Not verified:** the compactor on real data after the rewrite (only the earlier
  version ran on `person.customer`); a real Bronze run with the manifest (needs the new
  `ingest_table` to have written manifests first, so the first incremental after deploy
  still reads the glob); `INGEST_ORDERED=auto` sort cost on the 15M-row `customer`.
- **Caveats:**
  - Keep `LANDING_GRACE_HOURS` (`manifest.py`) equal to the compactor's `--grace-hours`.
  - Spark driver runs in `airflow_worker` (client mode): the Spark containers'
    `/dockervol` volume has no project code or `dbapi/api/.env`, and the worker's 6 GB is
    shared with ingestion and compaction.
  - `docker cp` into containers fails after the branch switch (stale file bind mount of
    `uv.lock`); `docker exec` works.
- **Next:** commit on the branch after a review; run the DAG once so manifests start
  accumulating; then drain the backlog gradually with
  `compact_landing.py --workers 4 --max-seconds 0 --tables <schema.table>`.

### 2026-11-28 (later still): Spark driver moved out of `airflow_worker`

- **Why:** the client-mode driver (4 GB) shared the worker's 6 GB with ingestion and
  compaction, and Airflow held Spark responsibilities. Standalone clusters reject
  `--deploy-mode cluster` for Python, so the driver needs a host on the Spark side.
- **Built (not committed):**
  - `spark-driver` service in `spark/docker-compose.yml` (same image, `sleep infinity`,
    2 CPU / 6 GB): mounts `../spark/src` and the generated `./conf` as `SPARK_CONF_DIR`,
    reads `dbapi/api/.env` for the manifest's Postgres settings, publishes 4040 (moved
    from `airflow_worker`), `SPARK_LOCAL_HOSTNAME=spark-driver` for the executors.
  - `SparkDriverSubmitOperator` (`airflow/dags/nexomart/common/spark_driver.py`):
    `docker exec` of `spark-submit` in that container through the Docker API, streams the
    output to the task log, `on_kill` sends SIGTERM. `nexomart_person_customer_dag` uses it.
  - `airflow_worker` mounts `/var/run/docker.sock` and joins its group via
    `group_add: DOCKER_SOCK_GID` (new var in `secrets.env` and `.example`; 1001 here).
- **Verified:** tiny job (driver host `spark-driver`, executors on the 3 workers), manifest
  JDBC read from the driver (`None` = glob fallback, no manifest rows yet), `on_kill`
  (exit 143, pidfile removed), DAG parses with 3 `SparkDriverSubmitOperator` tasks.
- **Found on the way:** the generated `spark/conf/spark-defaults.conf` was from 11-20
  with `spark.executor.cores 5` (template says 4, workers have 4): no executor could be
  placed ("Initial job has not accepted any resources"). `make generate-confs` fixed it.
- **Trade-off:** the Docker socket gives `airflow_worker` control of the host's Docker
  daemon. Legacy `advworks` DAGs still use `SparkSubmitOperator` in the worker, but it no
  longer has `/dockervol/spark/src` nor the 4040 port.
- **First real `person_customer` run (manual, 11-29), all three layers green:**
  - Bronze 30 min 25 s: listing job 13.2 min (2,519 tasks, one per day folder, ~4 s each,
    max 22 s; before: 48-160 s per task), write job 13 min. Read by glob: `landing_runs`
    still empty, so no manifest yet.
  - Silver failed twice with `OutOfMemoryError` in `ParseJsonTransformer`: it infers the
    JSON schema by `collect_list` of every row of `demographics` into one string, which does
    not fit for 15M rows. Fix (user's choice, temporary): `ParseJsonTransformer(schemas=...)`
    with the fixed DDL in `silver/schemas.py`. Validated on a 60k-row Bronze sample (same
    fields as inference; only `lifetime_value_score` DOUBLE vs BIGINT) and by a full scan of
    the 15,242,756 Postgres rows: no JSON key outside the DDL. Silver 7 min 22 s, Gold 2 min 41 s.
  - Back to the default later: drop `schemas=` in `silver/customer.py` (inference stays in
    the transformer for small batches).
- **Runtime config (`--runtime-conf`):** `common/run_config.py` (parse_conf, session_conf),
  entrypoint flag and `spark_conf` on `DeltaMergeWriter`, written by the user; `layer_task`
  forwards `conf=` to the operator for launch-time resources (reminder in memory).
- **Not verified:** the manifest read path with real manifests (needs a
  `nexomart_ingestion_dag` run), the `--runtime-conf` flag end to end on Bronze.
- **Compaction drain:** was stopped before the test (not running now); resume it with the
  detached command from `/dockervol/compaction-run` (snapshot of the branch).

### 2026-11-30: The small files came from the landing partition key; folders now follow the load date

- **Decision error:** the landing folder followed the business date (fact event date, dimension
  `created_at`; 2026-09-26) and on 2026-10-06 the dimensions were backdated over 2020→now. Together
  they made every ingestion run write one part into ~2,500 day folders per table. About 1,500 runs
  since 10-06 left ~8M objects (~5k per run, 400-600 parts per fact-table folder, ~3 rows per object
  in old folders) on a single HDD. The layout was picked for how it reads, without estimating objects
  per run. The compactor (11-28) treated the symptom, not the cause.
- **Wrong advice from me this session:** (1) predicted 18-22 obj/s with 8 compaction workers
  without measuring; (2) proposed `created_at = now()` for dimensions as the fix at the source, but
  it only covers dimensions, and the facts (partitioned by event date) are the worst folders
  (`salesorder` 612 objects per folder). The user's idea (folder = load date for every table) covers both.
- **Compaction drain measured (HDD-bound):** 4 workers 4.9 obj/s (250 folders, 50,654 objects in
  2h53), 8 workers ~1.3 obj/s (1,154 folders, 86,485 objects in 21h; load average 17, CPU idle:
  seek contention), 2 workers 4.8 obj/s (44 folders, 8,777 objects in 30 min). Drain now runs with
  `--workers 2` (since 11-30 19:31 -03). Pending: 41,888 of 52,010 folders unlisted, estimated 3-8M
  objects, ~17-20 days. A stray `pkill -f` inside `bash -c` matched its own command line (exit 143);
  use the `[c]ompact_landing` pattern.
- **Capacity:** compaction handles ~415k objects/day, about 78 ingestion runs/day at ~5.3k objects
  per run. October ran ~51 runs/day, November ~13/day, the 10-15 min design (~100/day) would not
  keep up. `nexomart_seeder_dag` is paused and ingestion is manual now, so nothing accumulates.
- **Change (not committed, not run end to end):** `ingestion_common.py` has `LANDING_PARTITION`
  (env `INGEST_LANDING_PARTITION`, default `load_date`): all rows of a run go to `<run_date>/`; the
  bulk `ORDER BY` only runs in `event_date` mode. `event_date` restores the old behavior.
- **Effect on ingestion:** a run should write ~31 objects (one per table per flush) instead of ~5k.
  Several runs per day add parts to one folder and the compactor merges it at 10 parts. Watermark,
  manifest and Bronze read are unchanged (Bronze `date_partition` is `current_date()`). Layout is
  mixed until the drain ends. Backdating `created_at` no longer affects the landing, only data depth.
  A run is KBs to a few MB per table, so 64 MB files need a lower ingestion cadence or a size/age gate.
- **Docs:** `CLAUDE.md`, `docs/INGESTION_INCREMENTAL.md`, `README.md` and
  `docs/DYNAMIC_RANDOMIZATION_GUIDE.md` updated to the load-date folder rule.
- **Open:** confirm ~31 objects with a first real ingestion run; bytes-per-row probe for the 64 MB
  question (running); choose the ingestion cadence; finish the backlog drain; commit.

### 2026-12-05: person.seller medallion pipeline and the person DAGs

Branch `feat/person-seller-table` (4 commits ahead of `devbranch`, not merged). The code was typed
by the user from code shown in the chat.

- **Silver:** `SELLER_DEMOGRAPHICS_DDL` (fixed schema, same reason as customer: inference does not
  fit in memory), `build_seller_silver_transformer()` and `ingestion_seller_silver` (merge key
  `seller_id`, clustered by `seller_id` + `date_partition`). `address` is a one-element array, so it is
  exploded; `FlattenTransformer` drops the root name as prefix, so the new `NestTransformer` wraps the
  struct first and the fields come out as `address_city`, `address_address_line`.
- **Gold (`person.seller_profile`):** `build_seller_gold()` is split from the job so it runs on small
  DataFrames. Rules in `domains/person/rules/`: country join, risk tier, value metrics, ABC class,
  lifecycle stage, data-quality flags. Full overwrite per run, partitioned by `country_code`.
- **Thresholds measured, not guessed:** `chargeback_high=0.10` and `rating_low=2.5` against the real
  table: 7,742 toxic (2.4%), 310,765 normal, nothing in between. A contract test reads the
  thresholds from `SellerRiskTransformer` and the chaos ranges from the seeder.
- **Seeder fact:** `address.country` is hard-coded to "Brasil" while `country_id` is random 1-15, so
  about 93% of sellers get `country_address_mismatch = true`. I first called this chaos; it is the seeder.
- **Delta confs bug:** `options={"optimizeWrite": ...}` is a silent no-op. They must go through
  `spark_conf={"spark.databricks.delta.optimizeWrite.enabled": ...}` on `DeltaMergeWriter`. Fixed in
  customer, country_region and seller silver.
- **Airflow:** generic `layer_task(schema, table, layer, extra_args, conf, application)` in
  `nexomart/common/layer_tasks.py` (task id `<layer>_<schema>_<table>`, entrypoint
  `entrypoint/<schema>/<schema>_<table>_app.py`), used with `partial(layer_task, "person")`. Three
  person DAGs: customer (TaskGroups customer + customer_email, gold after both), region (country_region
  and state_province in parallel, no gold) and seller (bronze -> silver -> gold). Graphs checked in
  `airflow_worker`. No trigger from region to seller yet: run the region DAG first on a new lake.
- **Entrypoints:** person apps moved to `entrypoint/person/`; `person_state_province_app.py` added.
  `state_province` silver now reads and writes `stateprovince` (was `state_province`).
- **Legacy DAGs hidden:** `airflow/dags/.airflowignore` with `advworks/` removes the 21 AdventureWorks
  DAGs (18 dimensions, 3 facts) from the UI. Delete the line to bring them back (re-scan in ~5 min). Not checked in the UI yet.
- **Tests:** `tests/spark_silver/` with silver (13), country join (5), chaos contract (3), rules (6)
  and gold (6). Last full run confirmed by the user: 27 passing, before `test_seller_gold.py`.
  Run with `uv run --no-project --with pyspark==4.1.1 --with delta-spark==4.1.0 --with pytest ...`
  (the root `.venv` has pyspark 3.5.8). The pyproject already has `-q`; a second `-q` hides the summary.
- **Mistake:** I wrote repo files (silver/seller.py, nest.py, the silver test) after "coloca o modelo".
  The rule is to show code in the chat and only write when asked to.
- **Compaction drain:** still running with 2 workers; 27,326 folders unlisted at 09:42 UTC, ~3.3
  folders/min. The PC must stay awake.
- **Open:**
  - run bronze -> silver -> gold for seller on real Delta/MinIO (nothing ran end to end);
  - full test run including `test_seller_gold.py` (expected 33);
  - the gold branch of the other person entrypoints is still `else: result = None`;
  - `cluster_by` of country_region silver is not the merge key; optional region -> seller trigger;
  - commit/merge into `devbranch` and the PR (text drafted in chat).

### 2026-12-10: Compaction drain finished; the load-date layout is confirmed

- **Drain done:** the last run (`--workers 2 --max-seconds 0`, started 12-03 17:36 UTC) ended with
  `36,982/36,982 folders visited, 8,681,624 objects merged into 30,265 files (0 folds,
  202,023,714 rows), 0 failures` after 472,564 s (5 d 11 h). Unlisted folders went from 41,888
  (11-30) to 0. Pace varied from 110 to 379 folders/h: recent-date folders hold fewer objects.
- **Leftover by design:** 4,013 folders with 2 to 9 parts (12,192 objects, 2 with a retry pending).
  The compactor only merges at `--min-parts 10` (default, `compact_landing.py`), so they stay as
  they are; each costs at most 9 objects per read. Forcing it (`--min-parts 2`) would take about
  40 to 60 min at 4.8 obj/s for almost no gain. Decision: leave them.
- **Load-date layout confirmed on real runs:** `ingestion_control.landing_runs` shows 18 files per
  run for 31 tables (177k to 321k rows per run), against ~5k objects per run before 11-30. Closes
  the "confirm ~31 objects" item (it is 18 files; the 31 is the table count).
- **Back in motion:** `nexomart_seeder_dag` is unpaused and runs every 10 min;
  `nexomart_ingestion_dag` is unpaused with manual runs of ~23 s each, all green.
- **Not verified / open:**
  - each seeder run takes 11 to 14 min on a 10 min schedule, so runs overlap; `max_active_runs`
    not checked;
  - the `compact_landing` task at the end of `nexomart_ingestion_dag`: not checked that it runs
    after the manual runs. Parts-per-folder grew 4,013 -> 4,031 folders (12,192 -> 13,344
    objects) between two checks, and nothing else is merging them now;
  - files are a few MB each, far from the 64 MB target (needs a lower ingestion cadence or a
    size/age gate);
  - the layout changes (`INGEST_LANDING_PARTITION=load_date`, manifest, compactor) were
    uncommitted in the 11-30 entry; not rechecked here.

### 2026-12-10 to 2026-12-12: humanresources.employee medallion pipeline, landing type drift

- **Employee data (12-10, PRs #48 devbranch / #49 main):** the generator was rewritten so the gold
  rules have something to find (org pyramid with one CEO, managers, terminations, birthdates, valid
  CPFs, local currency per country), and `migrate_employee_data.py` rewrote the ~243k existing rows
  once. Backup: `/home/doug/backups/hr_employee_2026-12-10.sql.gz`.
- **Salary in local currency (12-11):** salaries were drawn from the job band (BRL) and only the
  label changed, so a JPY or CLP employee looked paid almost nothing once converted. Fixed with
  `UNITS_PER_BRL` and `to_local()` in `samples/employee.py`, used by the seeder, the mutator and the
  migration. A one-time SQL update converted 226,341 rows (`updated_at = now()` so ingestion re-lands
  them); the mutator then rewrote 142 rows in BRL scale and they were converted again. Backup:
  `/home/doug/backups/hr_employee_fx_2026-12-11.sql.gz`.
- **Bronze, silver, gold for department, jobrole and employee:** entrypoints
  `entrypoint/humanresources/humanresources_<table>_app.py`, one DAG per table. The employee silver
  parses `role_attributes` with a fixed schema. The gold (`humanresources.employee_profile`) runs nine
  rules in dependency order: org and currency first, then compensation (it compares `salary_brl` with
  the BRL band), then geography, tenure, age, variable pay, hierarchy and quality. Partitioned by
  `department_id` (16 values, ~15k rows each; jobrole has 68 with a skew of 1 to 4,911), full
  overwrite because the hierarchy needs the whole table.
- **Checked live:** 10 rule tests pass; gold run gave 248,715 rows, 80 columns, no VOID column,
  mean `compa_ratio` 1.0 in JPY, USD and BRL, 95% of salaries inside the band (2.5% below, 2.5%
  above, the seeder's 5%), no `manager_missing`, hierarchy depth 4, 12,405 rows with a data-quality
  flag (6,212 invalid CPFs).
- **Landing type drift (12-12):** the bronze failed with `DELTA_MERGE_ADD_VOID_COLUMN` and then
  `SchemaColumnConvertNotSupportedException: DOUBLE vs bigint`. Cause, from the Parquet footers of
  the 2,800 employee files: `ingestion_common.py` builds each chunk with `pd.DataFrame(rows)`, and
  pandas types a column from that chunk's values. An integer column with a NULL becomes float64
  (Parquet DOUBLE); an all-NULL column becomes the null type. `state_province_id` was int64 in 2,730
  files and DOUBLE in 70; `manager_id`, `enddate` and `effective_enddate` were null-typed in 2,730.
  Spark takes one file's schema and fails on the others. A cast in the bronze or silver cannot help:
  the error is in the Parquet scan, before any transformer.
- **Delta facts learned:** a column that is NULL in every row is registered as `void`, and the
  merge refuses to add it. Delta only widens a type (`int -> long`); `double -> int` needs the table
  recreated. A MERGE casts the source to the type the target column already has, so changing the
  cast in a transformer does not change an existing table. A cast from a transformer only applies
  when the table is created.
- **Fixes:** (1) the 74 landing files with DOUBLE ids were rewritten with `pyarrow` (cast to int64,
  values compared with the byte-exact backup in
  `/home/doug/backups/landing_employee_double_2026-12-12/`); (2) `ParquetLandingReader` takes
  `schema_overrides`, applied over the inferred schema in `read()` and `read_paths()`; the employee
  bronze pins `manager_id`, `state_province_id`, `enddate`, `effective_enddate` (bigint) and
  `current_salary` (decimal(19,4), precisions differed per file); (3) the writer casts int2, int4 and
  int8 columns (by the cursor's `type_code`) to the nullable `Int64` (PR #52). The employee bronze and
  silver tables were dropped and recreated because the first bronze had registered a VOID column.
  After that the DAG ran green: bronze, silver, gold. A landing file written after the writer fix, with
  36 NULL ids out of 66 rows, is INT64.
- **Branches:** the long `feat/hr-department` mixed HR, seller, customer and formatting. It was split
  from a snapshot (`backup/pre-split-2026-12-12`) into HR, seller and a person/common branch, each
  from `origin/devbranch`. PRs #52 (landing writer), #53 (seller) and #54 (customer DAG, email dedup,
  ruff formatting) were merged into `devbranch` and the branches deleted. Main got PR #55 with only
  what it lacked: the landing writer, the `customer_email` dedup and the cores cap (not merged).
- **Spark notebook:** `notebooks/spark_explore.ipynb` runs local-mode Spark against the same Hive
  Metastore and MinIO. It is not tracked (`.git/info/exclude`, plus the jars it needs).
- **ANSI:** `spark.sql.ansi.enabled` stays false. With it on, the 33 casts over deliberately dirty
  data would fail the job instead of giving NULL; only 7 use `try_cast`.
- **Mistake:** `uvx ruff check --fix` ran on the whole repo (33 files changed) because the command
  that lists the files failed under the `rtk` git wrapper and left the list empty. Reverted with
  `git restore`; the tree had been clean.
- **Mistake:** after the branch split the checked-out branch no longer had the customer DAG and
  email fixes or the landing writer fix, and Airflow reads the working tree. Noticed only after the
  next failure.
- **Not verified / open:**
  - the customer DAG run started 12-12 (cores split 8 + 4 = 12 of 12 seen in the Spark master): the
    email silver with the dedup has not finished yet;
  - other tables may still hold old landing files with DOUBLE ids; not scanned;
  - non-integer all-NULL columns (timestamp, text) still land as the null type; only the employee
    bronze pins its own;
  - the employee bronze reads the whole landing with `read()`, not the manifest; not checked
    whether it appends the same rows on every run (the silver deduplicates with `KeepLatest`);
  - PR #55 to main is open and unmerged.

### 2026-12-12 to 2026-12-13: sales order event trail and the single seeder-mutator-ingestion chain

- **Question that started it:** `sales_eventlog` ran with `--orders 10` because the DAG never passed the
  flag, so the table held a handful of rows against millions of orders. Its purpose is to track how an
  order's status evolves without growing `salesorder`.
- **Decision:** one row per event (a JSONB array per order was rejected: every status change would
  rewrite the whole value and re-land the order in the parquet). Events follow the orders, no separate
  cap. Orders per run went from 20k-200k to **20k-100k** (about 95k-480k events per run).
- **Trail at creation:** `sales_order.py` reserves the ids from the sequence, bulk-copies the orders and
  then writes each trail from the final `order_status` and `order_date` (`build_trail_events`). New enum
  values `order_canceled` and `payment_refused`.
- **Every order ends closed:** older than 7 days is `finalized` 95% / `canceled` 5%; only recent orders
  can be in flight. New chaos *delayed close* (7-60 day stall at one stage, "atraso operacional" in the
  reason; `docs/CHAOS_DOCUMENTATION.md` 3.10.10).
- **Mutator:** `sales_order_mutate.py` is forward-only and logs the missing stages through
  `transition_events` (new `prepare_updates` and `on_update` hooks in `run_mutation`).
- **Single chain:** the 16 mutators moved into `nexomart_seeder_dag` as a `mutation` TaskGroup behind a
  `ShortCircuitOperator` gate (manual run or first tick of the hour), joined with `ALL_DONE` so
  ingestion still runs when the gate skips. `nexomart_mutator_dag` stays **paused** (docstring marks it
  superseded). I had first advised unpausing it; that was before this decision and was wrong afterwards.
- **Checked live:** 500 orders gave 2,428 events (finalized all end in `delivered`, canceled in
  `order_canceled`, 47 delayed trails); mutator over 600 sampled orders updated 356 and wrote 1,255
  events, forward transitions only.
- **Timing at maximum volumes (fixed maxima, quiet system):** `sales_order` 100k orders 73 s
  (485,037 events); sales ingestion 589,842 rows 10 s; seeding 178 s plus 80 s; 16 mutators 12 s;
  ingestion DAG 27 s. Manual run of the whole DAG 3 min 39 s. The 17:20 scheduled tick skipped the
  mutators and ingestion still succeeded. Worst tick estimated at about 5 minutes against a 10-minute
  schedule.
- **Open:**
  - orders created before this change have no trail and about half of the old orders are still open or
    partial (backfill deferred by the user; the old `sales_eventlog.py` is meant to become it);
  - the timing used fixed maxima, not random draws over several ticks;
  - the test data stays in the database (about 100k orders, 485k events, 50k purchase headers);
  - there is no sales medallion yet, so the events are not read downstream (a gold would use
    `collect_list(struct)` per order).

### 2026-12-13: backfill of the order event trail and of the purchase audit trail

- **Sales event trail backfill (`sales_eventlog_backfill.py`, PR #61):** gives each order that has no
  event the trail implied by its current status (finalized 5 events to `delivered`, partial_shipped 4,
  canceled 0-2 early stages plus `order_canceled`, partial_payment 1 `payment_refused`, open none).
  The events are built inside Postgres with `INSERT ... SELECT`, by `salesorder_id` range, one
  transaction per range, resumable (orders that already have events are skipped); `salesorder` is not
  touched. Dry run: 191.3M events for 48.5M orders. Run: **191,344,617 events in 434 batches, 4 h 55**;
  checked on a pilot of 342,842 events and on a late sample (trail and closing event match the status,
  no event after `created_at` or before `order_date`, no duplicates); a second dry run found **0**
  eligible orders left (55,055,937 orders have events).
- **Why it was slow, measured:** the same 455k-event batch on the real table gave about 3,900 events/s
  with all indexes, 27,700/s without the GIN on `event_data`, 47,300/s also without the `user_id`
  expression index and 99,900/s also without the unique `row_guid` (each variant a `DROP INDEX` inside
  a rolled-back transaction, so nothing changed). An empty copy of the table with all its indexes gave
  55,000/s: it said nothing, because the cost is the size of the GIN (3.9 GB at 28M rows, 31 GB at 223M).
  The GIN and the `user_id` index were dropped for the run and rebuilt with `CREATE INDEX CONCURRENTLY`:
  4 min and **2 h 31** (the estimate from a 2.27M-row sample, 1 to 1.5 h, was short: the disk was shared
  with the purchase backfill and the seeder). Disk went from 386 GB free to about 305 GB.
- **Ingestion had landed it all along:** it runs in the seeder chain, so `landing_runs` shows 151 runs
  with 222,256,289 `ordereventlog` rows (the table has 222.9M) and 43.3M `purchaseorderaudit` rows at
  23:58 UTC. I first said the events were not landed yet; that was wrong, I had not checked.
- **Purchase audit, the same question for purchases:** on a 9.8k header sample 90% had no audit row and
  the audited ones carried 66-108 copies of their trail (146-264 rows) spread from 2020 to 2026-07. Cause:
  the seeder drew `purchaseorderaudit.created_at` from a random past date while its pending-header query
  uses `max(created_at)` as a watermark, so the watermark stayed days behind, the same oldest headers
  were re-audited on every run and newer ones never were. The actions did not follow the status either
  (pending orders with `closed`, no action for canceled). Fix (PR #60): the trail follows the header
  status (`TRAIL_BY_STATUS`), `created_at` is the run time with the actions 1 ms apart, `AuditAction`
  gains `SUBMITTED` and `CANCELED`; 7 tests.
- **Cleanup:** the default partition `purchaseorderaudit_other` (157M rows, 36 GB, almost all duplicates)
  was truncated; no backup, the rows were generated and incoherent. The monthly partitions kept about
  2M old rows.
- **Purchase backfill (`purchase_purchaseorderaudit_backfill.py`, PR #63):** dry run 19.85M headers and
  ~50.1M rows; pilot of 100k headers checked (trail per status, no repeated action, approvers all
  managers, nothing in the default partition); full run **49,888,735 rows in 41 batches, 2 h 27**; a
  second pass found 0 headers left. Sample of 40,680 headers: 0 without a trail and 97.59% with exactly
  the expected trail. The other 2.41% are the 521,042 headers that already had a trail from the old
  seeder; the backfill skips any header with an audit row, so they keep it until the 45-day retention
  drops it. The rows are stamped with the run time, so they land in the monthly partition and age out
  with it, about 45 days later.
- **Small fix (PR #62):** a chunk whose `updated_at` is all NULL arrives as object dtype and the
  `fillna` for the watermark stamp printed pandas' downcasting FutureWarning once per 100k rows. Both
  columns go through `to_datetime` first. Same value, no warning (pandas 2.3.3 of the Airflow worker).
- **Branches:** PRs #60 to #63 merged into `devbranch`. Main got #64 with only the purchase audit fix and
  its backfill; the sales backfill script and the pandas fix stay on devbranch. Merged branches deleted.
  `docs/reorganize-by-sector` (docs only, not merged) was left as it was.
- **Mistake:** the first benchmark ran on an empty copy of the table and suggested the indexes were not
  the problem; the real table said otherwise.
- **Mistake:** I created a branch for a commit while the checkout was on the user's docs branch, moved it
  without noticing and had to switch back. Airflow reads the working tree, so the branch matters.
- **Not verified / open:**
  - the 2.1M old audit rows (521k headers) with the old trails;
  - the landing probably still holds the ~157M duplicated audit rows ingested before the fix (not checked);
  - ~~the purchase header mutator changes the status without writing the transition to the audit table~~
    (done, see the next entry);
  - no sales or purchasing medallion reads these tables yet.

### 2026-12-13 (later): the purchase header mutator logs its status changes and moves forward only

- **Why:** the audit trail now follows the header status, but the header mutator rewrote `status` and
  left the trail untouched, so a header moved to Completed kept a trail that stopped at `created`.
  It also picked its target at random (Approved, Shipped, Completed or Cancelled) whatever the current
  status, so closed orders were reopened.
- **Audit logging (PR #66):** an `on_update` hook, the same mechanism as the sales order mutator, writes
  the actions the new status adds to the old trail (`transition_actions` in `api/samples/purchase_audit.py`):
  pending -> approved adds submitted and approved, approved -> completed adds closed, anything ->
  canceled adds canceled. A change that adds no stage (completed -> approved) is `modified`; a
  spelling-only change (canceled -> Cancelled) is not logged. The requester is the header's own
  employee, the approver a manager, `created_at` is the run time, 1 ms apart.
- **Forward only (same PR):** `prepare_updates` drops the sampled orders that are already rejected,
  canceled or completed, and the rest move along `FORWARD_STATUS_TRANSITIONS` (pending ->
  waiting_approval, approved or canceled; waiting_approval -> approved, rejected or canceled; approved or
  shipped -> completed or canceled). Targets are the canonical lowercase statuses, so the mutator no
  longer writes `Shipped` (not in the `Status` enum) or capitalised variants; rows that already have
  them are still moved forward. Completed orders also get `ship_date` and `orderfinished_date`.
- **Checked:** 10 tests in `tests/purchasing`; live in the Airflow worker, first with 300 headers (255
  updated, 315 actions, 33 of them `modified` from the random reversals) and then with 600 after the
  forward-only change (269 updated, 289 actions: closed 121, approved 72, submitted 55, canceled 26,
  rejected 15, no `modified`, only forward steps).
- **Main:** PR #67 cherry-picks the two mutator commits (no conflicts); on a tree built from main the 10
  tests pass, ruff is clean and the mutator module imports. Main now has the purchase audit fix and
  backfill (#64) and the mutator (#67); it still lacks the sales backfill script and the pandas
  warning fix, on purpose.
- **Mistake:** PR #67 was merged before my import check on the main-based tree had passed (wrong
  `PYTHONPATH`, the `configs` package is at the repo root). Run again with the right path it passed.
- **Not verified / open:**
  - the first hourly run of the `mutation` TaskGroup with the new mutator, inside `nexomart_seeder_dag`;
  - existing headers keep their old statuses, including `Shipped` and the capitalised variants, until a
    mutation run moves them;
  - the 521k headers with the old trails (see the entry above).

### 2026-12-19: `create_tables.py` imports and optimizeWrite on the bronze writes

- **`create_tables.py` (PRs #69 dev, #70 main):** the refactor in `c1d5da6` dropped the 31 `api.models`
  imports, so `Base.metadata` was empty and the script created 0 tables. The imports are back (with
  `noqa F401` so the linter keeps them) and the docstring says how to run it from the Airflow worker
  (narrowed `PYTHONPATH`) and that it creates plain tables only, not the partitioned ones.
- **Bronze writes (PR #71, devbranch only):** `DeltaTableWriter` takes `spark_conf` like `DeltaMergeWriter`
  and applies it only around the write. The humanresources and person bronze scripts turn on
  `optimizeWrite` and `autoCompact`, as the silver layer already did.
- **Open:** #71 is not in main. The bronze scripts on the open schema branches (purchasing, product,
  warehouse, sales) already carry the same `spark_conf`.

### 2026-12-24: SCD type 2 writer, marketing medallion, bronze names, decimal drift

- **`DeltaMergeHistory` (PR #72 dev, #73 main):** a `DeltaMergeWriter` subclass for SCD type 2. A change in
  a tracked column closes the current row (`is_current=false`, `valid_to=<change time>`) and inserts the
  new version, in one `MERGE` over a staged DataFrame (the real-key copy of every source row plus a
  NULL-key copy of the changed rows, which never matches and so inserts). `row_hash` is a null-safe hash
  of `track_columns`; `effective_column` (optional) becomes `valid_from`. The source needs one row per
  key per batch. Checked in `spark-driver` on a scratch Hive database (new keys, unchanged batch, one
  change, several changes, a null in a tracked column, a re-run): 6 checks, all pass.
- **`schema_evolution` on `DeltaMergeHistory` (commit `34c0c20`, branch `fear/marketing-schema`, not in
  dev or main yet):** a `MERGE` with explicit actions does not evolve the schema, so the columns the batch
  brings and the target lacks are added with `ALTER TABLE ... ADD COLUMNS` first (old versions get
  NULL). With `schema_evolution=False` the insert is restricted to the columns the target has. 5 more
  checks, all pass. Changing `track_columns` on an existing table changes every hash, so every row gets
  one new version.
- **Marketing medallion (branch `fear/marketing-schema`, 4 commits ahead of devbranch, pushed, not merged):**
  bronze scripts for the 5 tables (moved from `raw/` to `bronze/` in `58d6deb`), now behind
  `IncrementalReader`; silver scripts for the 5 tables; `marketing_*_app.py` entrypoints. The JSON
  columns use fixed DDL strings in `silver/schemas.py` instead of inferring them: `creative_data`,
  the `dailyperformance` metrics, `mktsettings` and the `marketingadgroup` `targeting_criteria`.
  Each was run on 5,000 real rows: 0 rows parsed to null, the non-null count of every key equals the
  count in the raw JSON, and no flattened name collides with a table column.
- **Flatten and Normalize:** `FlattenTransformer` keeps struct fields under their bare name and
  prefixes deeper levels (`age_range_min_age`), and arrays stay arrays. The `Normalize*` transformers
  must come after it: `ColumnValidator` silently drops a column that does not exist yet or has another
  type, so a misplaced one does nothing and raises nothing. `NormalizeString` on `creative_data` had
  lowercased all the JSON text (20,000 of 20,000 headlines lost their case); the silver now normalizes only
  `ad_status` and `media_type`, after the flatten.
- **Decimal drift in the landing:** `spark.read.parquet(".../dailyperformance/*")` failed with
  `PARQUET_COLUMN_DATA_TYPE_MISMATCH` on `cost`. The ingestion writer infers the decimal precision
  of each file: `cost` has 7 variants (`decimal(4,4)` to `decimal(10,4)`), `conversion_value` 4,
  `marketingcampaign.total_budget` 3, and `end_date` is null-typed in some files and `timestamp[ns]` in
  others. Spark's vectorized reader fails on any mismatch. Workaround in the bronze scripts:
  `ParquetLandingReader(schema_overrides=...)` (`cost` and `total_budget` `DecimalType(19, 4)`,
  `conversion_value` `DecimalType(19, 2)`, `end_date` `LongType`, because Spark reads a `timestamp[ns]`
  column as a long). An override key that matches no column is ignored silently; I fixed one typo
  (`conversion_values`).
- **Bronze names reviewed on 4 other branches** against the real landing folders in MinIO. Names
  were wrong in purchasing (`purchase`, `purchasevendor`, `purchase_orderheader` instead of
  `purchasing`, `vendor`, `purchaseorderheader`), product (`product_category` and similar), warehouse
  (the write name differed from the read name), sales (`ordereventlog` read from schema `bronze` and
  written as `orderventlog`; `specialoffer_product` instead of `specialofferproduct`). Rule: read and write
  the same `(schema, table)` as the landing folder, because `IncrementalReader` finds the bronze table from
  the read name; if the write name differs, every run reads the whole landing again and duplicates it.
  Fixed in local commits `f0b4865`, `d18eb56`, `4cb00b0` and `4aca9d5`, **not pushed** (the remote
  branches still have the old names).
- **Branches:** the two `feat/delta-merge-history` branches (dev and main) were deleted after the merge.
- **Mistake:** my suggested DDL for the `dailyperformance` metrics had a `created_at: STRING` key, which
  collided with the table's own `created_at` after the flatten (`AMBIGUOUS_REFERENCE`). Removed; I should
  have run the DDL through the flatten before sending it.
- **Mistake:** the first test of the `cost` failure used `count()`, which prunes the column and never
  reads it; reading the column (`sum(conversion_value)`) is what reproduces a type mismatch.
- **Not verified / open:**
  - ~~no marketing bronze or silver table has been built yet~~ (the user ran the pipelines on 2026-12-25,
    see the next entry);
  - a full read of the 8,482 `dailyperformance` landing files with the overrides (hours on the HDD);
  - the decimal drift probably also hits sales, purchasing and warehouse (not scanned); the cause is
    still in the ingestion writer, which does not pin the decimal precision;
  - the four local-only name fixes need a push and a PR;
  - `feat/sales_schema` `specialoffer_product_app.py` imports `ingestion_specialoffer_product_silver` from
    `sales.silver.country_region`, which looks like a copy-paste.

### 2026-12-25: Trino removed; Power BI will read Gold through the Spark Thrift Server

- **Why:** nothing used Trino. dbt had no models, the `golddw` serving database was never created and no
  DAG called it, while its two containers reserved up to 6 CPUs and 18 GB. Spark covers the processing.
- **Done:** deleted `trino/`, its `make` targets, the `TRINO_*` and `POSTGRES_GOLD_DB` variables,
  `configs/profiles.yml` and the `trino` / `dbt-trino` packages in the Airflow image. Docs, contracts and
  the architecture diagram now show Spark SQL and the Spark Thrift Server.
- **Decided:** Power BI reads Gold directly, with no serving copy in Postgres. dbt stays for the Gold
  marts, with the `dbt-spark` adapter, configured when the first mart is written.
- **Verified:** a temporary Thrift Server (Spark image, `local[2]`) answered JDBC queries from another
  container on `nexomart_gold.humanresources_employee_profile` and `nexomart_gold.person_seller_profile`.
- **Not verified / open:** Power BI itself has not been connected; there is no `spark-thriftserver` service
  yet; the Airflow image was not rebuilt (it still carries `trino` / `dbt-trino`, unused).
- **Shipped:** PR #74, merged into `devbranch`. No CI check ran on it: the workflows live in
  `data_plataform/.github/workflows/` and GitHub only reads `.github/workflows/` at the repository root.

### 2026-12-25 (later): Trino's share of the machine given to Spark

- **Before:** 3 workers (12 cores / 24 GB of heap) and `spark-driver` with 2 cores. Trino reserved up to
  6 CPUs / 18 GB, but its containers had been stopped for 35 h, so the gain is in the budget, not in
  memory that was actually in use.
- **Measured first:** the container memory limits already added up to 61.5 GB on a 54.9 GB machine even
  without Trino. Real use outside Spark is much lower: Postgres and MinIO hold mostly page cache. Workers
  1 and 2 had reached their 10 GB limit, and `spark-driver` was seen at 203% CPU, its 2-core limit.
- **Done:** a 4th worker (16 cores / 32 GB of heap) and `spark-driver` at 4 cores: 6 CPUs and 10 GB. The
  other 8 GB were left as headroom, because the limits now add up to 71.5 GB. `WORKERS` defaults to 4 in
  the Makefile, and `make up` / `make up-spark` now pass it (they always started a single worker).
- **Why a 4th worker and not bigger ones:** one executor (4 cores / 8 GB) fills one worker, so the DAG
  settings (`spark.cores.max` in multiples of 4) keep working, and 16 cores matches `spark.cores.max=16`.
- **Verified:** applied live, without restarting the running containers. The master reported 4 workers,
  16 cores and 32 GB; a SparkPi run got 8 cores while `marketing_dailyperformance_silver` ran on the
  other 8.
- **Open:** memory has not been measured with all 4 workers under a heavy job. If the machine starts to
  swap, go back with `make scale-spark WORKERS=3`. `nexomart_person_customer_dag` and
  `nexomart_marketing_dailyperformance_dag` still cap their apps at 8 or 4 cores, so those jobs do not get
  faster alone; the extra worker helps them when jobs run in parallel.

### 2026-12-25: surrogate key on the SCD2 writer, marketing DAGs, pipelines run

- **Surrogate key (`DeltaMergeHistory(surrogate_key_column=...)`, off by default):** a BIGINT that
  identifies one version of a key, `xxhash64(<merge keys cast to string>, unix_micros(valid_from))`.
  Chosen over a Delta identity column because it is deterministic: a reprocess gives the same value and
  a fact can compute it without reading the dimension. (Identity columns also leave gaps and
  `create_clustered_delta` builds the table from the DataFrame schema; I did not test identity here.)
  Keys go in as strings and `valid_from` as epoch micros, so the value does not depend on the key's
  integer width or on the session time zone. It is not used to detect changes (`row_hash` does that, after
  the MERGE has matched the key). Turning it on for an existing table adds the column with NULL on the old
  rows. 8 checks in `spark-driver`, all pass: type, formula on every row, one distinct value per version,
  an unchanged batch adds nothing, off by default, turned on later, composite key.
- **Where it is on:** `channel_sk`, `ad_group_sk` and `campaign_sk`, the three marketing silvers that use
  `DeltaMergeHistory`. `advertise` and `dailyperformance` use `DeltaMergeWriter` (no history).
- **Review of those three silvers (the user fixed all of it):** `channel` had `effective_column="upated_at"`
  and `schema="markerting"`, so the write would have failed and a fixed name would have made every run
  re-read the whole bronze; `marketingadgroup` and `marketingcampaign` read `schema="bronze"` and the
  campaign used `marketcampaign`; `budge_type` was misspelled; `channel_group` does not exist in
  `marketing.channel` (it is `platform_name`); the adgroup cleaned `geo_location`, which the flatten turns into
  `geo_location_include` and `geo_location_exclude`.
- **Marketing DAGs:** four DAGs (`advertise` + `channel`, `dailyperformance`, `marketingadgroup`,
  `marketingcampaign`), `schedule=None`, bronze then silver per table. `layer_task` builds the entrypoint path
  as `entrypoint/<schema>/<schema>_<table>_app.py`; two entrypoints lacked the `_app` suffix, so their tasks
  would have failed at `spark-submit`. Renamed with `git mv`. `dailyperformance` passes `spark.cores.max=8`
  to both tasks, `spark.executor.memory=8g` to the bronze (one executor per 8G worker) and
  `shuffle.partitions=64` to the silver, where the merge shuffles. `airflow dags list-import-errors` was empty.
- **Pipelines:** the user ran the tests and the marketing pipelines and reports they finished successfully.
  I did not check the tables or `landing_runs` myself.
- **Mistake:** I said no table used `DeltaMergeHistory`; three silvers already did. I had not searched the
  code before saying so.
- **Not verified / open:**
  - the full read of the 8,482 `dailyperformance` landing files: the user's run is reported, not measured here;
  - the decimal drift in sales, purchasing and warehouse (not scanned); the cause is still in the ingestion
    writer;
  - the four name-fix commits on the purchase, product, warehouse and sales branches are still local.

### 2026-12-26 to 2026-12-27: ADBC ingestion, 3 bigger Spark workers, README

- **ADBC ingestion (PR #78 dev, #82 main):** the landing reader moved from psycopg2 + pandas to ADBC +
  pyarrow. Column types now come from the Postgres catalog, so `numeric(19,4)` always lands as
  `decimal(19,4)`. This fixes the cause of the decimal drift found on 2026-12-24. `--chunksize` is gone,
  because ADBC does not use it.
- **Measured** (median, Postgres to Parquet, no MinIO upload, 500k rows):

  | Table | Before | ADBC + pyarrow |
  |---|---|---|
  | `sales.salesorder` | 9.49 s / 2,028 MB | 4.42 s / 947 MB |
  | `marketing.dailyperformance` | 6.58 s / 1,185 MB | 2.15 s / 551 MB |

- **Old and new files together:** the customer, seller and jobrole bronzes pin their decimals with
  `schema_overrides`, and their six existing Bronze and Silver tables were widened to `decimal(19,4)`.
- **Verified:** the jobrole, seller, customer and employee DAGs ran with no duplicate key in Silver or
  Gold. A full `nexomart_ingestion_dag` run matched the manifest and the catalog on all 31 tables.
- **Spark workers (PR #79 dev, #82 main):** 3 workers of 5 cores / 12 GB (15 cores / 36 GB) replace the 4
  of 4 cores / 8 GB. One executor fills a worker, so `spark.cores.max` now goes in multiples of 5.
- **README (PR #80 dev, #81 main):** NexoMart is presented with an animated architecture diagram.
- **Open:** memory under a heavy job is not measured with the new workers. The sales, purchasing and
  warehouse bronzes still need the `(19,4)` override on their numeric columns.

### 2026-12-23 to 2026-12-31: product medallion pipeline (branch `feat/raw-product`)

- **Status:** code complete and pushed (`04bcc26`). Only the transformers are in devbranch (PR #83:
  `splitsku.py`, `unknownjsonkeys.py` and the `toDecimal.py` change); the bronzes, silvers, entrypoints
  and DAGs are not merged. The pipeline has not run on the real stack yet.
- **Bronze and Silver** for `product`, `productcategory`, `productmodel` and `productembedding`. All four
  silvers use `DeltaMergeHistory` (SCD type 2). `productdetails` is parsed with a fixed DDL
  (`domains/product/schema/schema.py`).
- **New transformers:** `SplitSkuTransformer` splits the SKU into `sku_name` and `sku_id`.
  `UnknownJsonKeysTransformer` records the JSON keys that the fixed DDL would drop in silence.
- **DAGs:** `nexomart_product_product_dag`, `nexomart_productcategory_model_dag` and
  `nexomart_product_productembedding_dag`, all with `schedule=None`, bronze then silver.
- **Streaming DAG:** `STREAM_COUNT` goes from 100 to 1,000 rows per table per cycle.
- **Bugs found in review on 2026-12-31, all fixed:**
  - `nexomart_product_dag.py` did not import: `TaskGroup(...) as product` replaced the `product` partial.
  - The category, model and embedding tasks pointed at entrypoints that do not exist
    (`product_product_category_app.py` instead of `product_productcategory_app.py`).
  - The `productmodel` entrypoint called the product silver, so the task could succeed without writing
    `productmodel`. Two entrypoints also called `main()` twice.
  - The model silver merged on `product_model_id` (the column is `productmodel_id`). The embedding silver
    read `productembeddings` (the bronze is `productembedding`) and tracked `category_name`, which that
    table does not have; it now tracks `source_data_hash`.
  - Two errors that raised nothing: `ExtractSizeTransformer("size")` turned every size into "Not Available",
    because it expects "Tam 36" and the JSON holds "36"; and `price`, `list_price` and `tax` stayed
    `double`, because `NormalizeToDecimal` accepted only strings. It now accepts float and double too.
- **Checked on `04bcc26`, in throwaway containers:** the 3 DAGs import and their 8 tasks point at existing
  files; each entrypoint calls the right function once (ingestion functions stubbed); the 4 silvers run
  twice in a row on local Spark with one sample row per table.
- **Not verified / open:**
  - the bronzes against the real landing, the writes to MinIO and the DAG runs (Airflow and Spark were
    stopped);
  - the PR of the rest of `feat/raw-product` into devbranch;
  - the bronze name fixes on the purchasing, warehouse and sales branches are still local commits. The
    product one (`d18eb56`) is pushed with this branch.

### 2026-12-31 to 2027-01-01: warehouse medallion pipeline (branch `feat/warehouse-schema`)

- **Status:** code complete and pushed (`b5d059d`), no PR into devbranch yet. The pipeline has not run on
  the real stack yet.
- **Bronze and Silver** for `warehouselocation`, `transactiontype`, `transactionhistory` and
  `productinventory`. `transactionhistory` uses `DeltaMergeWriter`; the other three silvers use
  `DeltaMergeHistory` (SCD type 2).
- **JSON schemas:** the 4 JSONB columns (`attributes`, `traceability_info`, `capabilities`,
  `geo_location`) have a fixed DDL in `domains/warehouse/schema/schemas.py`. Checked with 20,000 real rows
  per table: no value lost and no unknown key.
- **DAGs:** `nexomart_warehouse_productinventory_dag` (also runs `transactiontype`),
  `nexomart_warehouse_transactionhistory_dag` and `nexomart_warehouse_warehouselocation_dag`, all with
  `schedule=None`, bronze then silver.
- **Makefile, same branch:** `make start-postgres` starts Postgres without the minio-f disk, and
  `up-postgres` no longer needs that disk. `start` and `start-dev` bring Postgres up first.
- **Mistake (2026-12-31, 11:40):** a `jsonb_each` scan over all of `warehouse.transactionhistory` (37M
  rows), run to list the JSON keys, used up the 6 GB of the Postgres container and the kernel killed it.
  Postgres recovered by itself in under 1 second; the query was read-only and the log shows no data loss.
  A `TABLESAMPLE` query gave the answer in 5 seconds.
- **Bugs found in review on 2027-01-01, all fixed.** These stopped a job:
  - an unused `asyncpg` import (not in the Spark image) in the `transactionhistory` silver;
  - wrong table or column names in three silvers, for example `"transactiontype,"` with the comma inside
    the quotes;
  - a `gold` task for a layer the entrypoint does not accept, and `spark.cores.max=2` with 5-core
    executors, which would wait forever;
  - the 4 entrypoints still importing from `raw/` after the folder became `bronze/`.
- **These raised no error:**
  - `quantity` was not in `track_columns`, so the `productinventory` silver kept the old quantity;
  - `UnknownJsonKeysTransformer` received the parsed column. It only reads text, so it needs the
    `<column>_raw` copy;
  - the `schema_overrides` of `transactiontype` and `warehouselocation` were swapped. The reader ignores
    column names that the table does not have.
- **Checked on `b5d059d`, in throwaway containers:** the 3 DAGs import and their 8 tasks point at existing
  files; the 4 tables run bronze and silver through their entrypoints on simulated Parquet files with old
  and current types; the 4 silvers handle a second load with changed values.
- **Not verified:** the bronzes against the real landing, the writes to MinIO and the DAG runs (Airflow,
  Spark and MinIO were stopped).

### 2027-01-01: where each schema stands

| Schema | Bronze | Silver | Entrypoints | DAGs | Where |
|---|---|---|---|---|---|
| `person`, `humanresources`, `marketing` | done | done | done | done | devbranch and main (`marketing` has no Gold) |
| `product` | 4/4 | 4/4 | 4/4 | 3 | `feat/raw-product`, no PR yet |
| `warehouse` | 4/4 | 4/4 | 4/4 | 3 | `feat/warehouse-schema`, no PR yet |
| `sales` | 6/6 | 0/6 | 6, broken | 0 | `feat/sales_schema` |
| `purchasing` | 4/4 | 0/4 | 0/4 | 0 | `feat/purchase-schema` |

- **Open, `sales`:** the 6 entrypoints import `sales.silver.country_region`, which does not exist, so not
  even the bronze runs. Their file names also lack the `sales_` prefix that `layer_task` expects.
- **Open, `purchasing`:** the bronze scripts are in `domains/purchase/raw`; the other schemas use `bronze`.

---

## 4. Mistakes that repeated

| Pattern | Seen on | Rule going forward |
|---|---|---|
| Fix applied by hand, then lost | 2026-08-17 (GUCs), 2026-10-11 (stage fix) | Put it in versioned config and commit it the same day |
| Green job, silent failure | 2026-07-12, 2026-08-09 (chaos rows) | Fail loudly, exit non-zero, check the real output |
| Works at small volume, breaks at real volume | 2026-08-09, 2026-08-28 | Test at realistic volume early |
| Guard in the wrong place | 2026-10-04, 2026-10-05 | Put the guard where the container starts |
| Hardware blamed on software | 2026-09-01 to 2026-10-01 | Read the OS and disk logs first |
| Bind-mount on a late-attached disk | 2026-10-04, 2026-10-11, 2026-10-25 | `make stage`; identify disks by UUID |
| Files written when only code was asked for | 2026-11-01, 2026-12-05 | In learning sessions show code in the chat; write only on "digita" / "aplica" |
| Layout chosen without counting objects per run | 2026-09-26, 2026-10-06, 2026-11-28 | Estimate objects per run and file size before picking a partition key; scale workers only after measuring the disk |
| Column types decided by each batch's data | 2026-08-28 (JSONB), 2026-12-12 (DOUBLE and VOID ids) | Pin the Parquet types from the source database when writing, not from the values of a chunk |
| Bulk auto-fix without an explicit file list | 2026-12-12 | Build the list first, check it is not empty, never run `--fix` on a default path |
| Branches split while the running stack reads the working tree | 2026-12-12 | After a split, check the checked-out branch has every fix the stack needs |
| Advice given before a design change, repeated after it | 2026-12-13 | Re-check earlier advice against the current design before repeating it (the mutator DAG stays paused) |
| Benchmark on an empty copy of the table | 2026-12-13 | The cost of an index grows with its size: measure on the real table (a rolled-back `DROP INDEX` is enough) or on a copy of the same size |
| Saying what ran without checking the control table | 2026-12-13 | Query `ingestion_control.landing_runs` or the DAG runs before stating what was or was not landed |
| Switching the user's branch to make a commit | 2026-12-13 | Check `git branch --show-current` and the working tree first; use a worktree or switch back |
| Table names written from memory, not from the landing folders | 2026-12-24 | List the landing folders in MinIO before writing a bronze script; read and write the same `(schema, table)` |
| Saying what the code uses without searching it | 2026-12-25 | `grep` for the class before claiming where it is used |
| A check that cannot fail | 2026-12-24 | `count()` prunes columns; to reproduce a Parquet type error or test a DDL, read the column and run the flatten |
| A transformer or reader that skips a column in silence | 2026-12-24, 2026-12-31, 2027-01-01 | `ColumnValidator` ignores missing columns and unexpected types, and `schema_overrides` ignores unknown names: check the type and a sample value of the output, not only that the job finished |
| Full scan of a large table to answer a question about its shape | 2026-12-31 | Read `pg_class.reltuples` first; above about 5M rows use `TABLESAMPLE`, with `statement_timeout` and no parallel workers |

---

## 5. Useful commands

```bash
make setup && make up            # first time / full stack
make stage                       # re-stage bind mounts after a disk remount
make logs s=spark-master         # tail one container

# run one seeder inside the Airflow worker
docker exec -w /dockervol airflow_worker bash -c \
  "PYTHONPATH=/dockervol:/dockervol/dbapi uv run --project /dockervol python /dockervol/dbapi/api/seeder/<domain>/<file>.py --count 1000"

# create tables (must run inside the Docker network)
docker exec dbapi python create_tables.py
```
