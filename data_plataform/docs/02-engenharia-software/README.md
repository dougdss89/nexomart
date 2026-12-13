# Software engineering for data engineering

Everything that is code: API layers, seeders, shared modules, patterns, tests and CI. The full rules are in the root `CLAUDE.md`.

This comes after [01-modelagem-dados](../01-modelagem-dados/README.md): the tables exist on paper first, then the code that fills them.

## Documents here, in implementation order

The number prefix is the order in which each step was built, so the folder listing reads top to bottom as the project grew. Dates are when the file first entered git.

| # | File | Phase | Date | What it covers |
|---|---|---|---|---|
| 01 | [01_create_pipeline_schema.md](01_create_pipeline_schema.md) | Build | 2026-08-09 | The method: model, Pydantic schema, seeder, Repository/Service/Router, CLI and Airflow (same 5 steps as `CLAUDE.md`) |
| 02 | [02_walkthrough.md](02_walkthrough.md) | Build | 2026-03-19 | The method applied once: services layer of the `product` domain (the first thing coded) |
| 03 | [03_MIGRATION_GUIDE.md](03_MIGRATION_GUIDE.md) | Harden | 2026-04-19 | Moving an existing seeder to the chaos plus volume-limits pattern |
| 04 | [04_DYNAMIC_RANDOMIZATION_GUIDE.md](04_DYNAMIC_RANDOMIZATION_GUIDE.md) | Harden | 2026-04-19 | Volume and chaos-rate ranges drawn on every run, wired to Airflow |
| 05 | [05_CICD_SETUP.md](05_CICD_SETUP.md) | Ship | 2026-05-11 | GitHub Actions, linters, tests (local project) |
| 06 | [06_SEEDER_MICROBATCHING.md](06_SEEDER_MICROBATCHING.md) | Operate | 2026-09-05 (text dated 2026-08-17) | Why and how the seeders were resized for a 10-15 minute DAG cadence |

Why 01 comes before 02 although 02 was written first: 01 is the recipe and 02 is the first dish. Read the recipe, then see it done. Everything after 02 only
makes sense once the 3-layer stack and a seeder exist.

Where to start: building a new domain, open 01. Changing how much data a run produces, open 04 and then 06.

## Patterns in use

| Area | Pattern | Where |
|---|---|---|
| API | Repository, Service, Router; bulk insert, no for-loops | `dbapi/api/{repositories,services,routers}` |
| Models | `AuditMixin` on every table (`created_at`, `updated_at`, `is_active`, `row_guid`) | `dbapi/api/config/base.py` |
| Schemas | Pydantic mirrors the SQL model 1:1; `str` enums; `@model_validator(mode='after')` | `dbapi/api/schemas` |
| Seeders | argparse CLI with ranges; FKs read from the DB; chaos 5-10% | `dbapi/api/seeder` |
| Shared seeder code | `cli_common`, `mutator_common`, `quarantine` | `dbapi/api/utils` |
| Spark | Strategy (Reader, Writer), Decorator (`Logging*`, `Incremental*`), Composite (ordered transformers) | `spark/src/common`, `spark/src/transformers` |
| Domain rules | Separate from generic transformers; rule order matters | `spark/src/domains/<domain>/rules` |
| Ingestion | Watermark per table; manifest per run | `dbapi/api/seeder/ingestions` |
| Airflow | One TaskGroup per layer; generic `layer_task`; `SparkDriverSubmitOperator` | `airflow/dags/nexomart` |
| Guard rails | Sentinel file in container entrypoints | `postgres/`, `minio/` compose |
| Databricks | Template Method `Pipeline` with injected Reader, Transformers, Writer; factory per layer transition | `dev_platform/src/dev_platform` |

## Working rules that came out of mistakes

- Test with realistic volume early; `--count 2` hides most bugs.
- A seeder step that mutates data must keep it valid for the database (anomaly equals a flagged value or a real FK).
- Tests must assert the effect (the new column appeared with the right value), not only that the pipeline builds. Silent no-ops passed old tests.
- Never hardcode connection strings; one source of truth in `configs/secrets.env`.
- Commit a fix the day it is made. Show code in chat in learning sessions; write files only when asked.
- English for code, comments and docs; no emoji.
- Run Spark tests with the project's own command (root `.venv` has pyspark 3.5.8): see [04-processamento](../04-processamento/README.md#5-spark-runtime).

## Known stale links

`04_DYNAMIC_RANDOMIZATION_GUIDE.md`, `03_MIGRATION_GUIDE.md` and `05_CICD_SETUP.md` still link to files that are not where they say
(`../config/seeder_config.py`, `sales_order_EXAMPLE_WITH_CHAOS.py`, `.github/README.md`), and `02_walkthrough.md` uses absolute `file:///` links.
They were already broken before the 2026-12-13 reorganisation.
