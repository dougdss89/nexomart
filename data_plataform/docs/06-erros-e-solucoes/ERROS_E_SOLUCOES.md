# Errors and solutions catalogue

One place to look up "I have seen this before". Each row is symptom, cause, fix. Long postmortems stay
in their own file and are linked in the last column. Sources: [`daily.md`](../../daily.md), the README
"Known Issues", the postmortems in this folder, and the Databricks project `dev_platform` (its own
`daily.md` in the workspace folder `/Users/egcpdata@gmail.com/dev_platform`).

Tags: **[local]** = Docker stack (Postgres, MinIO, Hive, Spark, Trino, Airflow, dbapi).
**[dbx]** = Databricks project (DABs, Terraform, CI/CD).

Sections: 1. Seeders and data generation | 2. Postgres | 3. Ingestion and landing |
4. Spark, Delta and transformers | 5. Hive, Trino, dbt | 6. Airflow and stack bring-up |
7. Docker, WSL and disks | 8. Databricks: DABs, Terraform, CI/CD, Unity Catalog |
9. Repeated mistakes (process)

---

## 1. Seeders and data generation [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| Works with `--count 2`, fails at real volume | Formatted CNPJ (18 chars) overflowed `varchar(15)`; asyncpg caps one statement at 32,767 parameters | Batch size 10k to 1k; every fan-out seeder uses `insert_in_batches()` | [SEEDER_MICROBATCHING](../02-engenharia-software/06_SEEDER_MICROBATCHING.md) |
| One bad row kills a whole batch | Chaos produced values the DB rejects (fake `employee_id` FK, future `event_date`, 1535-dim or NaN pgvector) | A chaos anomaly must stay valid for the schema: null plus a metadata flag, or a real FK | [CHAOS_DOCUMENTATION](../01-modelagem-dados/CHAOS_DOCUMENTATION.md) |
| SCD2 vendor reuses the same PK for history and current rows; transfer from location A to A | Seeder logic | Distinct PK per version; reject equal source and target | daily 2026-08-09 |
| Seeder DAG too slow every 10 min | Fan-out seeders re-scanned the whole parent table; FK samplers pulled the full column | Anti-join plus high-water mark; server-side random sample; ranges resized per run | [SEEDER_MICROBATCHING](../02-engenharia-software/06_SEEDER_MICROBATCHING.md) |
| Seeders crash importing `api` | `PYTHONPATH` included `configurations/`, whose `api` package shadows `dbapi/api` | Keep it out of `PYTHONPATH`; run seeders in an isolated venv (`uv run --project`) because Airflow pins SQLAlchemy 1.4 | daily 2026-08-09 |
| About 93% of sellers get `country_address_mismatch = true` | The seeder hard-codes `address.country = "Brasil"` while `country_id` is random 1-15. It looked like chaos, it is the seeder | Known; fix the seeder if the flag must mean something | daily 2026-12-05 |
| Employee in JPY or CLP looks paid almost nothing after conversion | Salary drawn from the BRL band, only the currency label changed | `UNITS_PER_BRL` and `to_local()` in `samples/employee.py`; one-time SQL conversion of 226,341 rows with `updated_at = now()` so ingestion re-lands them | daily 2026-12-11 |
| `sales_eventlog` had a handful of rows against millions of orders | The DAG never passed `--orders` (default 10) | Trail is now written with the order (`build_trail_events`), one row per event; mutator logs status changes | daily 2026-12-13 |
| Mutator DAG: missing models, `DELETE` without `WHERE`, orphaned children, ID reuse collisions | 13 of 16 scripts lacked FK model imports; `bulk_hard_delete()` compiled to a bare `DELETE`; hard-delete on fan-out parents | Imports added; `WHERE` enforced; never hard-delete a parent that has fan-out children | [MUTATOR_DAG_FIXES](MUTATOR_DAG_FIXES.md) |

## 2. Postgres [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| Tuning and partitioning vanished after recreating the container | Applied by hand to a running container | GUCs in the compose `command:` from `PG_*` in `secrets.env`; partitioning as migrations `configs/postgresql/migrations/00x` | daily 2026-08-17 |
| `create_tables.py` turned partitioned tables back into plain ones | `create_all` cannot express partitioning | Re-run the partition migrations after it; check `pg_class.relkind` | daily 2026-08-25 |
| `create_tables.py` cannot resolve `pgprojeto` | The host name only exists inside the Docker network | `docker exec dbapi python create_tables.py` | daily 2026-08-25 |
| App expected `nexomarket_db`, init created `dougstore` | Init script out of sync with settings | Init script fixed; `create_tables.py` reads `settings.DATABASE_URL` | daily 2026-08-17 |
| Disk full; one marketing table at about 276M rows per month (800x normal) | Heavy seeding with no retention | 45-day partition retention (`retention.sql`) plus nightly `pg-maintenance.ps1` (retention, `fstrim`, stop PG, unmount, `Optimize-VHD`, remount): 381 GB freed, VHD 601 to 425 GB | daily 2026-10-02 |
| `purchaseorderdetail/audit` cannot be range-partitioned | PK lacked the partition key | Composite PK `(id, created_at)` | daily 2026-10-02 |
| PG started on an empty directory, real data (140 GB) hidden | Disk not mounted, container ran `initdb`, disk mounted over it later | Remove the container, confirm the mount, recreate. Guard: sentinel file `.nexomart_real_disk` checked in the entrypoint | daily 2026-10-04 |
| Maintenance script aborts on any stderr | PowerShell 5.1: `ErrorActionPreference=Stop` turns native stderr into fatal | Handle native exit codes explicitly | daily 2026-10-02 |
| Remount fails with "Operation not permitted" after the nightly job | Stale disk attach | `wsl --shutdown`. Four guards in `pg-maintenance.ps1` (abort if still mounted, no recreate on failed remount, no false "done OK", mount task logged). Identify the disk by ext4 UUID `f1977b24`, never `sdX` | daily 2026-10-25 |

## 3. Ingestion and landing [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| pyarrow fails on `uuid.UUID` | Python objects, not strings | Stringify | daily 2026-08-28 |
| `airflow_worker` OOM during ingestion | `pandas.read_sql_query(chunksize=...)` does not stream on a plain psycopg2 cursor | Named (server-side) cursor; memory flat at 1.2-1.5 GB. `.description` exists only after the first `fetchmany()` | [INGESTION_INCREMENTAL](../04-processamento/INGESTION_INCREMENTAL.md) |
| pyarrow fails on JSONB | Real dicts mixed with a malformed string from chaos | Normalise per value, not per column sample | daily 2026-08-28 |
| `ingest_sales` needed 4 tries to finish | Several stacked bugs, looked like a stuck task | Postmortem section in the doc | [INGESTION_INCREMENTAL](../04-processamento/INGESTION_INCREMENTAL.md) |
| Re-dated rows never reach the lake | Incremental selects `COALESCE(updated_at, created_at) > watermark`; backdated `created_at` alone sits below it | `stamp_dimension_history` also sets `updated_at = now()`. Facts and PO detail/audit are never backdated | CLAUDE.md, daily 2026-10-06 |
| Bronze read of `person.customer` very slow (stage of 2,511 tasks, 48-160 s each) | MinIO on an HDD, every object a 3-level directory tree; listing 250 objects cold took 19-27 s. About 8M tiny objects (about 5k per run) | Compactor (`compact_landing.py`: `part` to `compact` to `base`), manifest in `ingestion_control.landing_runs`, Spark reads only unconsumed files | daily 2026-11-20, 11-28 |
| Same small-file problem kept coming back | Root cause was the landing partition key: business date plus dimensions backdated to 2020 meant every run wrote into about 2,500 day folders per table | `INGEST_LANDING_PARTITION=load_date`: folder is the run date. About 18 files per run instead of about 5k | daily 2026-11-30, 12-10 |
| Compaction slower with more workers | HDD seek contention: 8 workers about 1.3 obj/s, 2 to 4 workers about 4.8 obj/s | Run with `--workers 2`; measure the disk before scaling workers | daily 2026-11-30 |
| `pkill -f` exit 143 | The pattern matched its own `bash -c` command line | Use the `[c]ompact_landing` bracket pattern | daily 2026-11-30 |
| Bronze: `DELTA_MERGE_ADD_VOID_COLUMN`, then `DOUBLE vs bigint` | pandas types a column per chunk: an int column with a NULL becomes float64 (DOUBLE), an all-NULL column becomes the null type. `state_province_id` was int64 in 2,730 files and DOUBLE in 70 | 74 landing files rewritten with pyarrow (backup kept); `ParquetLandingReader(schema_overrides=...)`; writer casts int2/int4/int8 to nullable `Int64` (PR #52) | daily 2026-12-12 |

## 4. Spark, Delta and transformers

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| [local] Airflow green, Silver table missing | 1 worker instead of 3; hardcoded `spark.executor.memory=12g` on an 8g worker; Iceberg vectorised reader SIGSEGV swallowed by `except` and exit 0 | `exit(1)` on failure in all 21 scripts; entrypoint checks `main()`; vectorisation off as a table property | [INCIDENTS](INCIDENTS.md) |
| [local] "Initial job has not accepted any resources" | Generated `spark-defaults.conf` was stale (`executor.cores 5`, workers have 4) | `make generate-confs` | daily 2026-11-28 |
| [local] App uses only 2 of 3 workers | `spark.cores.max=8` with `executor.cores=4` caps at 2 executors | Raise `spark.cores.max` to 12 | daily 2026-11-20 |
| [local] Silver `OutOfMemoryError` in `ParseJsonTransformer` | Schema inferred by `collect_list` of every row of `demographics` into one string (15M rows) | Fixed DDL via `ParseJsonTransformer(schemas=...)`; inference stays for small batches | daily 2026-11-28 |
| [local] `optimizeWrite` has no effect | `options={"optimizeWrite": ...}` is a silent no-op | Use `spark_conf={"spark.databricks.delta.optimizeWrite.enabled": ...}` on `DeltaMergeWriter` | daily 2026-12-05 |
| [local] Cast in a transformer does not change an existing table | MERGE casts the source to the type the target column already has; a transformer cast only applies at table creation | Drop and recreate the table (Delta only widens: int to long; double to int needs a rebuild) | daily 2026-12-12 |
| [local] Delta refuses to add a column | A column that is NULL in every row registers as `void` | Pin the type in the reader; recreate the table registered with VOID | daily 2026-12-12 |
| [local] Casts fail on chaos data after the Spark 4 upgrade | Spark 4 turns ANSI on | `spark.sql.ansi.enabled=false`; only 7 of 33 casts use `try_cast`; moving to `try_cast` is future work | daily 2026-11-16, 12-12 |
| [local] Jar conflicts, "Permission denied" on Ivy | 640 MB SDK re-sent per app; shared Ivy volume mixed uid 1000 and 50000 | Bake all jars into `$SPARK_HOME/jars` in both images (versions must match); drop `spark.jars.ivy`; DataFlint `spark4` artifact with instrumentation off (Janino error) | daily 2026-11-16 |
| [local] `IncrementalReader` duplicates rows on re-run | Tables without both timestamp columns are returned whole | Silver `KeepLatest`; all 31 tables now inherit `AuditMixin` | daily 2026-11-04 |
| [local] Employee bronze rereads the whole landing | Uses `read()`, not the manifest | Open: check whether it appends the same rows on every run | daily 2026-12-12 |
| [dbx] `CONFIG_NOT_AVAILABLE.SERVERLESS_DELTA_SCHEMA_AUTO_MERGE_ENABLED` | Serverless rejects the session conf | `.withSchemaEvolution()` on the Delta MERGE builder. `mergeSchema` is for `DataFrameWriter`, MERGE ignores it | dbx PR #39 |
| [dbx] `DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE` | Raw keeps one row per address (customer) or per department and salary band (buyer); MERGE needs one row per key | `DeduplicateTransformer` before the MERGE; do not sort by `enddate desc_nulls_last` (current row has null `enddate`) | dbx PR #34, buyer |
| [dbx] Income cast had no effect; `CAST_INVALID_INPUT`, `INVALID_ARRAY_INDEX` | `trim` and `coalesce(..., lit("0"))` returned strings again; ANSI is on by default in Spark 4 and serverless | `regexp_extract_all`, `try_element_at`, `try_cast` | dbx PR #36-38 |
| [dbx] Transformers that did nothing and no error | `ColumnValidator` drops unknown columns silently and is case-sensitive (`birthdate` vs `BirthDate`) | Schema contract test checks the new columns. Open: make the validator warn or fail | dbx PR #36-38 |
| [dbx] Options ignored | `overwriteSchema=true` applied after the caller's options | Caller must win: `opts.update(self._options)` | dbx PR #36 |
| [dbx] Rule matched nothing, no failure | `like(f"{prefix}%)")` with a stray `)`; `CleanStrings` upper-cased while `like` is case-sensitive; manager commission is `0`, not null, so `coalesce` never filled | Fix the pattern; lower-case consistently; condition "null or zero". Look at `printSchema()` and real values first | dbx PR #51 |

## 5. Hive Metastore, Trino, dbt [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| `relation "HIVE_LOCKS" does not exist` | `IS_RESUME: "true"` skipped `schematool`; autoCreateAll built only ORM tables | `IS_RESUME: "false"`; on a broken environment recreate the `metastore` DB once | README Known Issue 1 |
| Trino `HIVE_CANNOT_OPEN_SPLIT` on `SELECT *` after recreating a Delta table | Trino caches `_delta_log/000...0.json` for the old table at the same path | `CALL nexomart.system.flush_metadata_cache(...)` or restart Trino | README Known Issue 2 |
| Hive 4 Thrift timeout on `createTable` | Sessions `idle in transaction` block DDL | `max.threads=200`, `client.socket.timeout=120`, `idle_in_transaction_session_timeout='2min'` | README Known Issue 3 |
| dbt `__dbt_tmp` / `__dbt_backup` left in MinIO | `materialized='table'` renames atomically; failures orphan S3 paths | `DROP TABLE IF EXISTS ...__dbt_backup`; use `view` for direct projections | README Known Issue 9 |
| Image build or startup failures on 2026-06-28 | No `nc`/`curl` in the Hive image; Postgres JDBC driver missing; `unitycatalog-spark` and image tag not published; `hll` C extension failed to build; Airflow `ResolutionTooDeep` | Healthcheck via bash `/dev/tcp`, `wget`; add the driver; remove the packages and add `gcc` to the dbapi image; minimal Airflow requirements, no `cncf` extras. Check that an image tag exists before pinning | daily 2026-06-28 |

## 6. Airflow and stack bring-up [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| `airflow_worker`: `role "astro" does not exist` | Variables not expanded, started without `--env-file` | Always `make up-airflow` | README Known Issue 5 |
| Mutator DAG had no dependencies | Never wired | `nexomart_mutator_dag` is now superseded: the 16 mutators run as a `mutation` TaskGroup inside `nexomart_seeder_dag` behind a `ShortCircuitOperator`; joined with `ALL_DONE`; old DAG stays paused | daily 2026-12-13 |
| Seeder run (11-14 min) longer than its 10 min schedule | Overlapping runs | Open: check `max_active_runs` | daily 2026-12-10 |
| Customer DAG failed after the branch split | Airflow reads the working tree and the checked-out branch lacked the fixes | After a split, confirm the checked-out branch holds every fix the stack needs | daily 2026-12-12 |
| `docker cp` fails after switching branches | Stale file bind mount of `uv.lock` | Use `docker exec` | daily 2026-11-28 |
| Running DAG graph hides 21 legacy DAGs | `advworks/` in `airflow/dags/.airflowignore` | Delete the line to bring them back | daily 2026-12-05 |

## 7. Docker, WSL and disks [local]

| Symptom | Cause | Fix | Detail |
|---|---|---|---|
| `docker restart` fails mounting `docker-desktop-bind-mounts/...` | Restart reuses a stale bind hash | Never restart containers with WSL bind mounts: `docker rm -f` and recreate | README Known Issue 4 |
| MinIO healthy but `localhost:9000` times out, ports empty in `docker inspect` | Port forwarding not reconciled, or a host process owns the port | `ss -tlnp \| grep -E ':9000\|:9001'` first; then `up -d --force-recreate minio` | README Known Issue 6 |
| MinIO starts empty | Data disk not mounted, Docker made an empty directory | Mount the disk (admin PowerShell), `docker rm -f minio`, unmount the stale bind, `make up-minio`. Guards `make check-minio-disk` and `check-postgres-disk` | README Known Issue 7 |
| `no such file or directory` on `bind-mounts/<distro>/<hash>` | Docker re-exports WSL bind sources only for disks present at start; late disks lose them | `make stage` (`stage-minio-f` plus `stage-postgres`), a prerequisite of `init`, `start`, `start-dev`. Hash is `sha256(source_path)` | README Known Issue 8 |
| Docker Desktop will not start for a month | Thought to be `docker_data.vhdx` and WSL. Real cause: the USB disk on F: was failing writes (Ntfs Event 141) | Read the Windows System log and disk health before killing processes | daily 2026-09-01 to 10-01 |
| `wsl --terminate docker-desktop` wedged the whole WSL service | Done on a slow engine | Do not terminate; restart cleanly | daily 2026-09-01 |
| Recurring console window popup | The mount task cold-booted the VM every 5 minutes | `KeepAliveWSL` task holding `sleep infinity` in the foreground. A detached `setsid` process does not survive in WSL | daily 2026-10-06 |
| Scheduled task shows "Last Result 0" but did nothing | `conhost --headless` always reports 0 | Log to a file and read it | daily 2026-10-25 |
| An uncommitted fix was lost | The 2026-10-11 stage fix was never committed | A fix that is not committed does not exist | daily 2026-10-25 |
| `uvx ruff check --fix` changed 33 files | The command listing the files failed under the `rtk` git wrapper and left the list empty | Build the list first, check it is not empty, never `--fix` a default path; reverted with `git restore` | daily 2026-12-12 |

## 8. Databricks: DABs, Terraform, CI/CD, Unity Catalog [dbx]

| Symptom | Cause | Fix |
|---|---|---|
| `terraform plan` showed `advworks_prd` to `advworks_dev` and 5 destroys (nearly destroyed prod) | `var.catalog` default was `advworks_dev` while the prod state held `advworks_prd` objects; the fix was applied to `schemas.tf` but forgotten in `grants.tf` | `local.catalog = terraform.workspace == "prod" ? ...` in every file; stopped before the apply. Always read the plan before applying |
| Terraform apply tried to delete imported catalogs (`Catalog is not empty`) | Imported `storage_root` is ForceNew and the config did not declare it | `ignore_changes = [storage_root]` plus `prevent_destroy = true`; `force_destroy` stays false |
| `Metastore storage root URL does not exist` creating a catalog | Account with Default Storage cannot create catalogs through the API without `storage_root` | Create by UI or SQL, then `terraform import` |
| `Schema 'advworks.raw' does not exist` in grants; grant before schema | Schema referenced by string, so no dependency edge | `depends_on` or reference the resource (`databricks_schema.layers[each.key]`) |
| `Duplicate local value definition` | `catalog` defined in two files | One definition |
| `Error acquiring the state lock` | An `apply` was running | Wait; do not force-unlock |
| Terraform state mix-ups between dev and prd | One state per workspace | `terraform workspace show` before any command; `terraform.tfstate.d/` per workspace |
| `terraform import` expected to "create if missing" | It only adopts what exists | Create first, then import |
| `databricks_grants` removed other grants | It is authoritative; `databricks_grant` is additive | Use `databricks_grant` for shared resources |
| `PERMISSION_DENIED ... SELECT on Table 'advworks_prd.raw.customer'` | `MODIFY` does not imply read in Unity Catalog; local tests as the table owner hid it | Grant `SELECT` too; `grants get-effective` shows inherited grants, `grants get` only direct ones; keep `grants.tf` equal to what was applied |
| Job key rename recreated jobs | Renaming a resource key is destroy plus create | `bundle deployment unbind` (old key still in config), rename, `bind <new key> <job_id>`, `plan`. The state is shared between the terminal and CD, so merge the rename to `main` quickly |
| `bundle deploy --dry-run` | Does not exist | `bundle plan` |
| `bundle validate` passed but the run failed | Validate does not check broken resource references, wheel paths (`../../dist/*.whl` after moving a job folder) or `python_wheel_task` entry points | Run `bundle plan` in CI; check entry points in `pyproject.toml` |
| `include: jobs/**/*.yml` loaded one level only | DABs `**` matches a single directory level | Explicit globs `jobs/*.yml`, `jobs/*/*.yml`, `jobs/*/*/*.yml` |
| `multiple resources ... same key` | Copy-pasted `customer_orchestrator` key in the buyer orchestrator | Unique keys |
| `validate -o json 2>/dev/null` hid a real error | stderr discarded | Validate with `--strict` and stderr visible. `mode: development` needs the username in `name_prefix`, which conflicts with plain `DEV_` |
| CI could not see the secrets | Created as environment secrets | Repository secrets, or declare `environment:` in the job |
| CI failed on `databricks-connect` | Needs Python 3.12 or 3.13, runner used 3.14 | Remove from the dev group; `requires-python = ">=3.11,<3.13"` |
| Wheel refused on serverless | `requires-python ==3.12.*` on a 3.11 runtime; `delta>=0.4.2` is the wrong PyPI package | Relax to `>=3.10`; drop it, the runtime ships Delta |
| CI red after merging the previous stacked PR | GitHub tests an old merge combination and re-run reuses it | Close and reopen, or "Update branch". For stacked PRs use merge commits, not squash |
| Seed job went to prod `UNPAUSED` | No default pause | Every new job ships `PAUSED`; `presets.trigger_pause_status` |
| Seed failed in Spark | `pa.timestamp("ns")` not readable by Spark | Use `"us"` |
| SP recreated, grants broken | New Application ID; display name does not resolve in `permissions` | Use the Application ID (UUID); update `variables.yml` and redo grants |
| `DIRECTORY_PROTECTED` under `/Workspace/Users/0000...` | Placeholder SP id | Real Application ID |
| `git push` refused ("without workflow scope") | Token lacks the `workflow` scope | `gh auth refresh -s workflow`; remote over SSH |
| Git folders in the workspace: "Refusing to merge unrelated histories" after a history rewrite | Hashes changed, trees equal | Compared the trees, then `git fetch origin && git reset --hard origin/main` in the Web Terminal. Do not press Push (66): it would resend the old history |
| `git commit --amend` then push rejected | Hash changed | `--force-with-lease` |

## 9. Repeated mistakes (process)

Copied from `daily.md` section 4 and extended with the Databricks side. The rule is the useful column.

| Pattern | Rule |
|---|---|
| Fix applied by hand, then lost | Versioned config, committed the same day |
| Green job, silent failure (Airflow 2026-07, `ColumnValidator`, `like(")")`) | Fail loudly; check the real output; tests must assert the effect |
| Works at small volume, breaks at real volume | Test at realistic volume early |
| Guard in the wrong place | Put the guard where the container starts |
| Hardware blamed on software | Read OS and disk logs first |
| Layout chosen without counting objects per run | Estimate objects per run and file size before choosing a partition key |
| Column types decided by each batch's data | Pin types from the source database |
| Bulk auto-fix without an explicit file list | Build the list first |
| Branches split while the running stack reads the working tree | Verify the checked-out branch has every fix |
| Plan not read before apply (Terraform) | Read `forces replacement` and `destroy` line by line; `prevent_destroy` |
| `validate` trusted as proof | It is not: run `plan`, then the job |
| Assumption not checked against real data | `printSchema()` and sample values before writing a rule or a seed |
