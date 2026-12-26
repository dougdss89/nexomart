"""
Shared plumbing for the nexomart landing-zone ingestion scripts (dbapi/api/seeder/ingestions/).

One script per OLTP schema (see CLAUDE.md's 7 domains) reads every table currently in that
Postgres schema and lands it as raw Parquet in MinIO's `landing` bucket, under
`nexomart/<schema>/<table>/<YYYY-MM-DD>/part-<run_ts>-NNNNN.parquet` — the Bronze entry point
described in docs/nexomart_requisitos.md (FR-03/FR-04). Triggered right after the seeders
finish, see the `ingestion` TaskGroup in airflow/dags/nexomart/seeder/nexomart_seeder_dag.py.

Partitioned Hive-style by date, one folder per day, `<schema>/<table>/<YYYY-MM-DD>/part-*.parquet`
(2026-09-26). Since 2026-11-30 the default (`INGEST_LANDING_PARTITION=load_date`) names the folder
after the run's own UTC date for every table, so each run writes ~one part per table; the event and
creation dates remain as columns inside the files. Folders written before that change are still
named after the event date. The rest of this section describes the legacy
(`INGEST_LANDING_PARTITION=event_date`) rule, where the date depends on whether the table is a fact
or a dimension:

- **Fact tables** (transactional/event tables — `sales.salesorder`, `sales.returnorder`,
  `sales.ordereventlog`, `purchasing.purchaseorderheader`, `warehouse.transactionhistory`,
  `marketing.dailyperformance`) partition by their own **event date** column (`order_date`,
  `transaction_date`, `date_ref`, ...) — see `FACT_EVENT_DATE_COLUMNS`. That's the date the
  business event actually happened, not when the row was inserted.
- **Dimension tables** (everything else with an AuditMixin `created_at`) partition by
  `created_at`, same as before.
- The one table with neither (`product.productcategory`, predates AuditMixin — see
  `_has_audit_columns`) has no date to key off at all, so it falls back to `run_date` (this
  ingestion run's own UTC date).

Every table writes each fetched batch split into one Parquet part per distinct partition-date
found in that batch, so a row lands in the partition matching its own event/creation date rather
than when this ingestion run happened to execute — an incremental run (see below) can land rows
into a partition folder from days ago, appending alongside whatever that day's earlier runs
already wrote there. The full per-run timestamp (`run_ts`) goes into every part's filename so
concurrent/same-day runs (or runs touching the same historical partition) never collide or
overwrite each other's parts — this is always additive, never a replace.

Deliberately independent of Postgres' own physical partitioning (5 tables are RANGE-partitioned
by month in Postgres, see `configs/postgresql/migrations/`, e.g. `sales.salesorder_2026_06`,
`..._other`): `list_schema_tables()` queries `pg_class` filtered to `NOT relispartition`, so a
`SELECT *` always runs against the logical parent and Postgres itself fans it out across
partitions transparently — this landing zone never mirrors PG's monthly partition boundaries or
partition-child table names as separate "tables". (A `pg_tables`-based lookup, which is where
this used to read from, doesn't have that guarantee: `pg_tables` returns *both* the logical
parent — `relkind='p'` counts as a "table" there too, unlike plain `pg_class` filtering — *and*
every one of its partition children as separate rows, e.g. `sales.salesorder` showed up as 6
"tables" instead of 1. That silently landed `salesorder_2026_06`/`salesorder_other`/etc. as their
own landing folders alongside `salesorder/` itself, confirmed 2026-09-26 against the actual
MinIO layout — fixed here.)

Connections are built from the same PGUSER/PGPWD/POSTGREIP/PGPORT/PGDATABASENAME settings the rest
of dbapi uses for asyncpg — never a second, hardcoded connection string (CLAUDE.md's "Zero
Hardcode" rule). A psycopg2 engine handles the control tables; the data itself is read over ADBC.

Tables are discovered from `pg_class` (see `list_schema_tables()`) rather than hardcoded, so a
schema migration that adds a table doesn't silently leave it out of the landing zone.

Reads stream over ADBC (2026-12-26): the driver runs the query as a binary COPY and hands back Arrow
record batches (~16 MB each), so no Python object is created per value and memory stays bounded by
`FLUSH_ROWS` regardless of table size (sales.ordereventlog alone is ~380M rows). It replaced a
psycopg2 named cursor + pandas: 53-69% less read-to-Parquet time and about half the memory on
sales.salesorder and marketing.dailyperformance. The column types come from the Postgres catalog,
never from the data (see `_landing_columns`), so every part of a table has the same schema.

Incremental extraction (2026-09-04): every run used to re-read the *entire* table, every time —
harmless at the row counts this had when the ingestion DAG was young, but by the time
marketing.dailyperformance reached 18.7M rows / 15GB a single re-scan ran 30+ minutes and grew
memory usage the whole time, starving other concurrently-scheduled tasks in the same
worker container of RAM (observed OOM-killing an unrelated product ingestion task that
happened to run at the same time — not a product-specific bug, just the first victim of the
shared container's memory ceiling). `ingest_table()` now filters on
`COALESCE(updated_at, created_at) > watermark`, using the same AuditMixin columns every table
already carries, and advances a per-(schema, table) watermark (stored in
`ingestion_control.watermarks`, self-bootstrapped on first use — see `_ensure_watermark_table`)
to the extraction's own start time once a run succeeds. This is deliberately a stepping stone,
not a replacement for real CDC: it's poll-based (still costs a scan of the *changed* rows every
run, just not the unchanged ones) and has no way to see a row that was updated and then deleted
between two runs. When CDC (e.g. Debezium/logical replication) lands, it replaces this polling
watermark with continuous WAL streaming — the day-partitioned Parquet landing structure this
writes to doesn't need to change either way. See docs/INGESTION_INCREMENTAL.md.

Part counter and compaction (2026-11-28): every run appends one part per day folder it touches,
and since dimensions' `created_at` is spread over 2020->now (see cli_common.stamp_dimension_history)
a run touches nearly every day folder, so folders accumulate ~one object per run (200+ after a
couple of months). On MinIO's spinning disk every object costs several seeks (each one is a
directory tree on disk: `part-*.parquet/<uuid>/part.1`), so reading the landing cold takes hours.
`flush()` therefore counts parts per day folder in `ingestion_control.landing_parts`, and
compact_landing.py (last task of nexomart_ingestion_dag) merges the folders that reach a threshold
into one `compact-*.parquet`, keeping the day layout. See that script for details.

A couple of tables predate AuditMixin and have neither column (`product.productcategory`, as of
this writing) — `_has_audit_columns()` detects that per-table and falls back to a full scan for
just that table rather than crashing or silently skipping it.
"""

import io
import os
import time
from datetime import UTC, datetime

import adbc_driver_postgresql.dbapi as adbc
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from api.config import settings, write_on_minio
from sqlalchemy import create_engine, text

LANDING_BUCKET = "landing"
LANDING_PREFIX = "nexomart"
# Arrow type each Postgres type lands as, keyed by `information_schema.columns.udt_name`. Integers
# are always INT64 and timestamps always nanoseconds: that is what every file already in the landing
# holds (Spark reads them with spark.sql.legacy.parquet.nanosAsLong). Types not listed here land as
# their Postgres text form, see `_landing_columns`.
ARROW_TYPES = {
    "int2": pa.int64(),
    "int4": pa.int64(),
    "int8": pa.int64(),
    "float4": pa.float64(),
    "float8": pa.float64(),
    "bool": pa.bool_(),
    "date": pa.date32(),
    "timestamp": pa.timestamp("ns"),
    "timestamptz": pa.timestamp("ns", tz="UTC"),
}
# Rows buffered per table before the day partitions are flushed. Every record batch can be spread
# over every event date, so writing a part per date per batch yields ~one tiny file per day per batch
# (millions of ~40-row objects for a big backfill, which is slow on MinIO). Buffering this many rows
# and writing one part per date per flush keeps the object count down.
# Memory grows with it (~1-2 KB per fact row held), so the default is sized for the steady-state
# airflow-worker `mem_limit` (6g), and a normal incremental run reads far less than that per table,
# so it buffers the whole delta and flushes once (one file per date per run).
# A one-time full backfill (watermark at epoch) reads tens of millions of rows; raise the worker's
# memory first, then override with INGEST_FLUSH_ROWS to make fewer/larger files.
FLUSH_ROWS = int(os.environ.get("INGEST_FLUSH_ROWS", "1000000"))
# Which date names the landing day folder. `load_date` (default): every row of a run goes to the
# folder of the run's own UTC date, so a run writes ~one part per table instead of one per event
# day it touches (fact event dates and dimension created_at are spread over 2020->now, which made
# each run create ~2,500 tiny objects per table on MinIO's HDD). The business dates stay inside the
# data. `event_date` restores the old per-event-day folders (fact event column / dimension created_at).
LANDING_PARTITION = os.environ.get("INGEST_LANDING_PARTITION", "load_date")
MINIO_WRITE_MAX_ATTEMPTS = 4
MINIO_WRITE_BACKOFF_SECONDS = 2  # doubles each retry: 2s, 4s, 8s

# Fact (transactional/event) tables partition by their own business event-date column instead
# of `created_at` — see module docstring. Anything not listed here (all dimensions, plus the
# purchasing detail/audit lines that have no single event-date column of their own) keeps the
# `created_at` default. Event-date columns here are nullable in the schema (server_default
# `now()`, not `nullable=False`) even though the seeders always populate them, so
# `_split_by_partition_date` coalesces with `created_at` defensively rather than assuming NOT
# NULL.
FACT_EVENT_DATE_COLUMNS: dict[tuple[str, str], str] = {
    ("sales", "salesorder"): "order_date",
    ("sales", "returnorder"): "requested_date",
    ("sales", "ordereventlog"): "event_date",
    ("purchasing", "purchaseorderheader"): "order_date",
    ("warehouse", "transactionhistory"): "transaction_date",
    ("marketing", "dailyperformance"): "date_ref",
}

WATERMARK_SCHEMA = "ingestion_control"
WATERMARK_TABLE = "watermarks"
# Per-(schema, table, day-folder) count of Parquet objects in the landing zone, maintained by
# `flush()` and consumed by compact_landing.py. NULL = "never counted" (a folder that predates the
# counter or was created before its table was bootstrapped), which the compactor resolves by
# listing that one folder.
LANDING_PARTS_TABLE = "landing_parts"
# One row per (schema, table, run): the Parquet objects that run wrote plus the watermark window it
# covers. This is the manifest the Bronze IncrementalReader reads instead of listing the landing.
LANDING_RUNS_TABLE = "landing_runs"
# Whether the extraction query is ordered by the partition date. Ordered, a flush holds a few
# consecutive days instead of all ~2,500, so a bulk load writes ~1 object per day folder instead of
# one per folder per flush. "auto" orders only bulk loads (watermark at EPOCH: first load or
# backfill), where it pays for the sort; an incremental run's rows are spread over the whole
# history whatever the order. "always"/"never" force it.
INGEST_ORDERED = os.environ.get("INGEST_ORDERED", "auto")
# Default watermark for a (schema, table) that has never been ingested — old enough that
# `> EPOCH` matches every existing row, giving a full backfill on the first run.
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _sync_database_url(driver: str = "+psycopg2") -> str:
    """Sync counterpart of settings.DATABASE_URL (which is asyncpg-only)."""
    return (
        f"postgresql{driver}://{settings.PGUSER}:{settings.PGPWD}"
        f"@{settings.POSTGREIP}:{settings.PGPORT}/{settings.PGDATABASENAME}"
    )


def connect_adbc():
    """ADBC connection the table data is read through (use it as a context manager)."""
    return adbc.connect(_sync_database_url(driver=""))


def list_schema_tables(engine, schema: str) -> list[str]:
    """Logical tables only. Deliberately reads `pg_class`/`pg_namespace` instead of the simpler
    `pg_tables` — see module docstring for why: `pg_tables` returns a partitioned table's
    children (e.g. `salesorder_2026_06`) *and* its logical parent as separate rows, so a naive
    listing double- (or 6x-, for `salesorder`) counts a single logical table. Filtering to
    `NOT relispartition` keeps only the logical tables (plain `relkind='r'` tables, plus a
    partitioned table's own `relkind='p'` parent), so one `SELECT *` per row here always targets
    the parent and lets Postgres fan it out across partitions itself."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT c.relname FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = :schema AND c.relkind IN ('r', 'p') AND NOT c.relispartition "
                "ORDER BY c.relname"
            ),
            {"schema": schema},
        )
        return [r[0] for r in rows]


def _ensure_watermark_table(engine) -> None:
    """Self-bootstraps the control table — no separate migration step to remember, and it's a
    no-op after the first call anywhere (any schema's ingestion script can trigger it)."""
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{WATERMARK_SCHEMA}"'))
        conn.execute(
            text(f'''
            CREATE TABLE IF NOT EXISTS "{WATERMARK_SCHEMA}"."{WATERMARK_TABLE}" (
                schema_name text NOT NULL,
                table_name text NOT NULL,
                last_watermark timestamptz NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (schema_name, table_name)
            )
        ''')
        )


def _has_audit_columns(engine, schema: str, table: str) -> bool:
    """AuditMixin gives every model `created_at`/`updated_at`, but a couple of tables predate
    it (see module docstring) — those fall back to a full scan instead of erroring on a filter
    against columns that don't exist."""
    with engine.connect() as conn:
        count = conn.execute(
            text(
                "SELECT count(*) FROM information_schema.columns "
                "WHERE table_schema = :schema AND table_name = :table "
                "AND column_name IN ('created_at', 'updated_at')"
            ),
            {"schema": schema, "table": table},
        ).scalar()
        return count == 2


def get_watermark(engine, schema: str, table: str) -> datetime:
    _ensure_watermark_table(engine)
    with engine.connect() as conn:
        row = conn.execute(
            text(
                f'SELECT last_watermark FROM "{WATERMARK_SCHEMA}"."{WATERMARK_TABLE}" '
                "WHERE schema_name = :schema AND table_name = :table"
            ),
            {"schema": schema, "table": table},
        ).first()
    return row[0] if row else EPOCH


def set_watermark(engine, schema: str, table: str, ts: datetime) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(f'''
                INSERT INTO "{WATERMARK_SCHEMA}"."{WATERMARK_TABLE}" (schema_name, table_name, last_watermark)
                VALUES (:schema, :table, :ts)
                ON CONFLICT (schema_name, table_name)
                DO UPDATE SET last_watermark = EXCLUDED.last_watermark, updated_at = now()
            '''),
            {"schema": schema, "table": table, "ts": ts},
        )


def _ensure_landing_parts_table(engine) -> None:
    """Self-bootstraps the part counter, same pattern as `_ensure_watermark_table`."""
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{WATERMARK_SCHEMA}"'))
        conn.execute(
            text(f'''
            CREATE TABLE IF NOT EXISTS "{WATERMARK_SCHEMA}"."{LANDING_PARTS_TABLE}" (
                schema_name text NOT NULL,
                table_name text NOT NULL,
                day text NOT NULL,
                parts integer,
                updated_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (schema_name, table_name, day)
            )
        ''')
        )
        # parts counts the raw `part-*` objects only; compacts counts `compact-*` files; a folder
        # whose parts were too young to merge gets retry_after so it isn't re-listed every run.
        conn.execute(
            text(f'''
            ALTER TABLE "{WATERMARK_SCHEMA}"."{LANDING_PARTS_TABLE}"
                ADD COLUMN IF NOT EXISTS compacts integer NOT NULL DEFAULT 0,
                ADD COLUMN IF NOT EXISTS retry_after timestamptz
        ''')
        )


def _ensure_landing_runs_table(engine) -> None:
    with engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA IF NOT EXISTS "{WATERMARK_SCHEMA}"'))
        conn.execute(
            text(f'''
            CREATE TABLE IF NOT EXISTS "{WATERMARK_SCHEMA}"."{LANDING_RUNS_TABLE}" (
                schema_name text NOT NULL,
                table_name text NOT NULL,
                run_ts text NOT NULL,
                from_wm timestamptz NOT NULL,
                to_wm timestamptz NOT NULL,
                max_stamp timestamptz,
                row_count bigint NOT NULL DEFAULT 0,
                paths text[] NOT NULL DEFAULT '{{}}',
                created_at timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (schema_name, table_name, run_ts)
            )
        ''')
        )
        conn.execute(
            text(f'''
            CREATE INDEX IF NOT EXISTS landing_runs_to_wm_idx
            ON "{WATERMARK_SCHEMA}"."{LANDING_RUNS_TABLE}" (schema_name, table_name, to_wm)
        ''')
        )


def finish_run(
    engine,
    schema: str,
    table: str,
    run_ts: str,
    from_wm: datetime,
    to_wm: datetime,
    max_stamp,
    row_count: int,
    paths: list[str],
) -> None:
    """Records the run's manifest and advances the watermark in ONE transaction, so a table's
    watermark never moves past a run the manifest doesn't know about (the Bronze reader trusts
    that the manifests form an unbroken chain: each run's `from_wm` is the previous `to_wm`).

    `paths` are relative to `<LANDING_PREFIX>/<schema>/<table>/` (`<day>/part-<run_ts>-NNNNN.parquet`).
    Runs that wrote nothing are recorded too (empty `paths`) so the chain has no holes."""
    with engine.begin() as conn:
        conn.execute(
            text(f'''
                INSERT INTO "{WATERMARK_SCHEMA}"."{LANDING_RUNS_TABLE}"
                    (schema_name, table_name, run_ts, from_wm, to_wm, max_stamp, row_count, paths)
                VALUES (:schema, :table, :run_ts, :from_wm, :to_wm, :max_stamp, :row_count, :paths)
                ON CONFLICT (schema_name, table_name, run_ts) DO UPDATE SET
                    from_wm = EXCLUDED.from_wm, to_wm = EXCLUDED.to_wm,
                    max_stamp = EXCLUDED.max_stamp, row_count = EXCLUDED.row_count,
                    paths = EXCLUDED.paths
            '''),
            {
                "schema": schema,
                "table": table,
                "run_ts": run_ts,
                "from_wm": from_wm,
                "to_wm": to_wm,
                "max_stamp": max_stamp,
                "row_count": row_count,
                "paths": paths,
            },
        )
        conn.execute(
            text(f'''
                INSERT INTO "{WATERMARK_SCHEMA}"."{WATERMARK_TABLE}" (schema_name, table_name, last_watermark)
                VALUES (:schema, :table, :ts)
                ON CONFLICT (schema_name, table_name)
                DO UPDATE SET last_watermark = EXCLUDED.last_watermark, updated_at = now()
            '''),
            {"schema": schema, "table": table, "ts": to_wm},
        )


def record_parts(engine, schema: str, table: str, days: list[str]) -> None:
    """Adds one Parquet part to each day folder in `days`. A folder seen for the first time is
    stored as NULL (unknown count) rather than 1: it may already hold parts written before this
    counter existed, and compact_landing.py resolves NULL by listing that single folder."""
    if not days:
        return
    with engine.begin() as conn:
        conn.execute(
            text(f'''
                INSERT INTO "{WATERMARK_SCHEMA}"."{LANDING_PARTS_TABLE}" (schema_name, table_name, day, parts)
                VALUES (:schema, :table, :day, NULL)
                ON CONFLICT (schema_name, table_name, day)
                DO UPDATE SET parts = "{LANDING_PARTS_TABLE}".parts + 1, updated_at = now()
            '''),
            [{"schema": schema, "table": table, "day": day} for day in days],
        )


def _landing_columns(engine, schema: str, table: str) -> tuple[str, pa.Schema]:
    """Returns the SELECT list and the Arrow schema `schema.table` lands with, both derived from the
    Postgres catalog. Inferring the types from the rows (what the pandas writer did) made the
    Parquet type depend on each run's data: `total_amount numeric(19,4)` landed as decimal(8,4) or
    (10,4) depending on the largest value, and an all-NULL column landed as the null type, which
    Spark can't read together (SchemaColumnConvertNotSupportedException).

    - `numeric(p,s)` is read as text (ADBC has no numeric type) and cast to decimal(p,s). NaN, which
      a decimal can't hold, lands as NULL.
    - Everything outside `ARROW_TYPES` (uuid, jsonb, varchar, enums, pgvector, a numeric with no
      declared precision) lands as its Postgres text form. For jsonb that also preserves the
      malformed scalars the chaos engineering rules inject on purpose."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT column_name, udt_name, numeric_precision, numeric_scale "
                "FROM information_schema.columns "
                "WHERE table_schema = :schema AND table_name = :table ORDER BY ordinal_position"
            ),
            {"schema": schema, "table": table},
        ).fetchall()
    select, fields = [], []
    for name, udt, precision, scale in rows:
        column = f'"{name}"'
        if udt in ARROW_TYPES:
            select.append(column)
            fields.append(pa.field(name, ARROW_TYPES[udt]))
        elif udt == "numeric" and precision is not None:
            select.append(f"NULLIF({column}, 'NaN')::text AS {column}")
            fields.append(pa.field(name, pa.decimal128(precision, scale)))
        else:
            select.append(f"{column}::text AS {column}")
            fields.append(pa.field(name, pa.string()))
    return ", ".join(select), pa.schema(fields)


def _write_parquet_with_retry(object_name: str, data: bytes) -> None:
    """Uploads one Parquet part to MinIO, retrying transient write failures with backoff.

    Root cause (found running all 7 schemas concurrently for real via nexomart_ingestion_dag,
    2026-08-28): MinIO itself logged `IncompleteBody` errors on its own internal bucket-usage
    scanner files during the run, alongside a `put_object` failing with the same error on a
    `marketing.dailyperformance` part — disk I/O contention on WSL2's virtualized disk under
    several concurrent multi-hundred-MB uploads, the same root cause already documented for the
    seeders in docs/SEEDER_MICROBATCHING.md. Only ever 1 part out of dozens failed per occurrence
    (confirmed twice), so this is a transient per-request blip, not a systemic problem worth
    giving up parallelism for (unlike the seeders' fix, which serializes 3 specific heavy tasks —
    not appropriate here since any of the 7 schemas' writes could be the one that blips).
    """
    for attempt in range(1, MINIO_WRITE_MAX_ATTEMPTS + 1):
        if write_on_minio(LANDING_BUCKET, object_name, data):
            return
        if attempt == MINIO_WRITE_MAX_ATTEMPTS:
            raise RuntimeError(f"Failed to write {object_name} to MinIO after {attempt} attempts")
        wait = MINIO_WRITE_BACKOFF_SECONDS * (2 ** (attempt - 1))
        print(
            f"   ⚠️  MinIO write failed for {object_name} (attempt {attempt}/{MINIO_WRITE_MAX_ATTEMPTS}), retrying in {wait}s..."
        )
        time.sleep(wait)


def _split_by_partition_date(data: pa.Table, partition_column: str) -> list[tuple[str, pa.Table]]:
    """Splits the buffered rows into one table per distinct partition date, so each can be written
    to its own Hive-style date partition. `partition_column` is a fact table's own event-date column
    (`FACT_EVENT_DATE_COLUMNS`) or `created_at` for dimensions. Fact event-date columns are nullable
    in the schema (server_default `now()`, not enforced NOT NULL) even though the seeders always
    populate them, so a null value here falls back to `created_at` per row rather than crashing or
    silently dropping the row — `created_at` itself is `nullable=False` on AuditMixin
    (configs/api/base.py), so it's always a safe final fallback."""
    stamps = pc.coalesce(
        data[partition_column].cast(ARROW_TYPES["timestamptz"]), data["created_at"]
    )
    days = pc.strftime(stamps, format="%Y-%m-%d")
    order = pc.sort_indices(days)
    ordered = data.take(order)
    partitions = []
    offset = 0
    for group in pc.value_counts(days.take(order)).to_pylist():
        partitions.append((group["values"], ordered.slice(offset, group["counts"])))
        offset += group["counts"]
    return partitions


def ingest_table(
    adbc_conn,
    engine,
    schema: str,
    table: str,
    run_date: str,
    run_ts: str,
) -> int:
    """Streams `schema.table` into MinIO landing as one Parquet part per partition-date found in
    each `FLUSH_ROWS` rows, reading Arrow record batches over ADBC (`connect_adbc`) instead of
    buffering the whole resultset. Returns row count.

    With the default `LANDING_PARTITION=load_date` every row goes to the `<run_date>/` folder.
    With `event_date`, the partition date is the table's fact event-date column
    (`FACT_EVENT_DATE_COLUMNS`) if it's a fact table, else `created_at` for a dimension — see
    module docstring. Parts land under
    `<partition date>/`, appending alongside any other run's parts already sitting in that same
    date folder — `run_ts` (unique per run) is folded into every part's filename so no two runs
    can collide on `part-NNNNN.parquet` and overwrite each other, even when they're both writing
    into the same historical partition. Tables without a `created_at` column (see
    `_has_audit_columns`) have no date to key off at all, so they fall back to `<run_date>/`
    instead, same as before.

    Incremental by default: only rows with `COALESCE(updated_at, created_at) > watermark` are
    read, where `watermark` is this table's last successful extraction (EPOCH — matching
    everything — on the first run). The new watermark is captured *before* the query runs and
    only persisted after a successful extraction, so a row written mid-run is never lost (it
    just won't be picked up until next run, same as a row written a second later would be).
    Tables without both audit columns (see `_has_audit_columns`) always get a full scan.
    """
    has_audit_columns = _has_audit_columns(engine, schema, table)
    _ensure_landing_parts_table(engine)
    _ensure_landing_runs_table(engine)
    watermark = get_watermark(engine, schema, table) if has_audit_columns else None
    partition_column = FACT_EVENT_DATE_COLUMNS.get(
        (schema, table), "created_at" if has_audit_columns else None
    )
    by_event_date = LANDING_PARTITION == "event_date" and partition_column is not None
    extract_start = datetime.now(UTC)

    # Bulk load = nothing landed yet or a backfill reset the watermark. Ordering it by the partition
    # date makes each flush hold consecutive days, so a day folder is written once instead of once
    # per flush (a 360M-row backfill of marketing.dailyperformance would otherwise write ~360
    # flushes x 2,524 folders = ~900k objects). Costs a sort on the Postgres side, and only helps
    # when the folders follow the event date: with load_date there is a single folder per run.
    bulk = has_audit_columns and watermark <= EPOCH
    order_by = ""
    if (
        by_event_date
        and has_audit_columns
        and (INGEST_ORDERED == "always" or (INGEST_ORDERED == "auto" and bulk))
    ):
        order_expr = (
            "created_at"
            if partition_column == "created_at"
            else f'COALESCE("{partition_column}", created_at)'
        )
        order_by = f" ORDER BY {order_expr}"

    select, landing_schema = _landing_columns(engine, schema, table)
    query = f'SELECT {select} FROM "{schema}"."{table}"'
    if has_audit_columns:
        # The watermark is inlined because ADBC can't run a parameterized query as a COPY, the fast
        # path this relies on. It comes from our own control table, never from user input.
        query += (
            " WHERE COALESCE(updated_at, created_at) > "
            f"'{watermark.isoformat()}'::timestamptz{order_by}"
        )

    total_rows = 0
    with adbc_conn.cursor() as cur:
        cur.execute(query)
        part = 0
        buffered: list[pa.RecordBatch] = []
        buffered_rows = 0
        written_paths: list[str] = []  # relative to <prefix>/<schema>/<table>/, for the manifest
        max_stamp = None  # newest COALESCE(updated_at, created_at) seen, for the manifest

        def flush() -> None:
            """Writes one Parquet part per buffered partition date, then empties the buffer."""
            nonlocal part, total_rows, buffered_rows
            files = 0
            data = pa.Table.from_batches(buffered)
            partitions = (
                _split_by_partition_date(data, partition_column)
                if by_event_date
                else [(run_date, data)]
            )
            for partition_date, written in partitions:
                buffer = io.BytesIO()
                pq.write_table(written, buffer, compression="snappy")
                object_name = f"{LANDING_PREFIX}/{schema}/{table}/{partition_date}/part-{run_ts}-{part:05d}.parquet"
                _write_parquet_with_retry(object_name, buffer.getvalue())
                written_paths.append(f"{partition_date}/part-{run_ts}-{part:05d}.parquet")
                total_rows += written.num_rows
                part += 1
                files += 1
            record_parts(engine, schema, table, [day for day, _ in partitions])
            print(
                f"   flushed {buffered_rows:,} rows -> {files:,} parts across {files:,} date partitions ({total_rows:,} total)"
            )
            buffered.clear()
            buffered_rows = 0

        for batch in cur.fetch_record_batch():
            if not batch.num_rows:
                continue
            if has_audit_columns:
                stamp = pc.max(pc.coalesce(batch["updated_at"], batch["created_at"])).as_py()
                max_stamp = stamp if max_stamp is None else max(max_stamp, stamp)
            buffered.append(batch.cast(landing_schema))
            buffered_rows += batch.num_rows
            if buffered_rows >= FLUSH_ROWS:
                flush()
        if buffered_rows:
            flush()
    adbc_conn.commit()  # closes the read-only transaction the query ran in

    if has_audit_columns:
        finish_run(
            engine,
            schema,
            table,
            run_ts,
            from_wm=watermark,
            to_wm=extract_start,
            max_stamp=max_stamp,
            row_count=total_rows,
            paths=written_paths,
        )

    return total_rows


def ingest_schema(schema: str) -> None:
    """Lands every table currently in `schema` into the nexomart landing zone."""
    engine = create_engine(_sync_database_url())
    try:
        now = datetime.now(UTC)
        run_date = now.strftime("%Y-%m-%d")
        run_ts = now.strftime("%Y%m%dT%H%M%SZ")
        tables = list_schema_tables(engine, schema)
        print(
            f"📦 Ingesting schema '{schema}' -> s3://{LANDING_BUCKET}/{LANDING_PREFIX}/{schema}/ "
            f"({len(tables)} tables, ingestion_date={run_date}, run_ts={run_ts})"
        )

        total_rows = 0
        with connect_adbc() as adbc_conn:
            for table in tables:
                rows = ingest_table(adbc_conn, engine, schema, table, run_date, run_ts)
                total_rows += rows
                print(f"✅ {schema}.{table}: {rows:,} new/changed rows landed")

        print(f"🏁 Schema '{schema}' done: {total_rows:,} total rows across {len(tables)} tables")
    except Exception as e:
        print(f"❌ Ingestion of schema '{schema}' failed: {e}")
        raise
    finally:
        engine.dispose()
