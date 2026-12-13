# Roadmap

Direction in releases, not in weeks. Short-term items live in [07-proximos-passos](../07-proximos-passos/README.md). Release numbers are a working plan,
not git tags (they mirror the root README checklist). Detailed reasoning: [ENGINEERING_DEBATE_AND_ROADMAP.md](ENGINEERING_DEBATE_AND_ROADMAP.md),
[AI_ML_ROADMAP.md](AI_ML_ROADMAP.md), [LESSONS_LEARNED_GAB_DATAOPS.md](LESSONS_LEARNED_GAB_DATAOPS.md).

## Track 1: local platform (NexoMart)

### Shipped

| Release | Content |
|---|---|
| v0.1 | Docker stack, `make` targets, secrets-driven config |
| v0.2 | Synthetic OLTP: 7 domains, 31 tables, 3-layer dbapi, seeders with ranges and chaos, anomaly catalogue |
| v0.3 | Seeder, mutator, ingestion and streaming DAGs; watermark ingestion; history spread; quarantine bucket |
| v0.4 | Postgres tuning, partitioning, retention, VHD compaction, disk guards, bind-mount staging |
| v0.5 | YAML data contracts, drift gate, CI/CD |
| v0.6 | Spark framework on Delta: reader, writer, validators, transformers |
| Since v0.6 | Spark 4.1.1 and Delta 4.1.0; landing compaction, manifest and load-date layout; Spark driver container; person and humanresources medallion; order event trail with a single seeder-mutator-ingestion chain |

### Next

| Release | Content | Depends on |
|---|---|---|
| v0.7 Bronze | Bronze per table for all 7 schemas, `nexomart_bronze_dag` after ingestion, Bronze contracts | Landing stable (done) |
| v0.8 Silver and DQ | Great Expectations from the chaos catalogue, quarantine tables, correction job, prototype on `marketing` then generalise; Silver contracts enforced | v0.7 |
| v0.9 Gold and dbt | Dimensions and facts from the bus matrix, dbt models and tests, serving layer in Postgres `golddw`, Gold contracts; choose Power BI path | v0.8 |
| v0.10 Hardening | Remove Iceberg and `advworks`, durable partitioning, repo rename and CI paths, tests for Spark transformers | any time |
| v1.0 | One command from seed to Gold, every layer under contract and DAG-orchestrated, runbook and diagrams refreshed | v0.9 |

### Later

| Release | Content |
|---|---|
| v1.1 Marketplace | PJ sellers as a dimension across sales and product |
| v1.2 NexoBank base | KYC, digital account, ledger, PIX, cards |
| v1.3 Credit | Consumer credit and seller working capital; scores in Spark, written back to Postgres (reverse ETL) |
| v1.4 Investments | CDB, LCI, Treasury, funds; daily yield in Spark; CDI, Selic, IPCA from the Banco Central API |
| v1.5 AI/ML | Demand and inventory forecasting first, then semantic search and RAG over the catalogue |
| Backlog | CDC and Kafka with schema registry and outbox, OpenTelemetry, OpenLineage in DAGs, Alembic migrations |

Design rule for the expansion (requirements only, nothing coded): feedback loops close through state in the database and reverse ETL, never circular calls;
high-volume derived facts are computed in Spark, not in seeders.

## Track 2: Databricks (`dev_platform`)

Source: README roadmap in the Databricks project; Deploys 1 and 2 done.

| Deploy | Content | State |
|---|---|---|
| 1 Delivery foundation | CI on pull requests, CD on `main`, tidy repo | done |
| 2 Customer trusted completeness | Derived customer type and income wired, schema contract extended | done |
| Beyond the original plan, done | Terraform infra, prd workspace, job prefixes, salesperson and buyer domains, Genie Space as code, Delta Sharing for landing | done or in PR |
| 3 Data quality and idempotency | Runtime DQ checks, MERGE idempotency test, incremental landing to raw | open |
| 4 Governance | Apply the tags taxonomy through a job, column-level PII tags | open |
| 5 `enriched` layer | First factory, job and orchestrator task; engine decision (jobs or Lakeflow Declarative Pipelines) | open |
| 6 More domains | Remaining AdventureWorks domains reusing the factory template | open |
| 7 Infra hardening | Remote Terraform backend, `terraform plan` and `apply` in CI | open |

## Track 3: learning and career (outside the platform code)

Study plan, certifications, and content strategy live in [09-conteudo-e-estudos](../09-conteudo-e-estudos/). The platform is the anchor project:
local open-source first, Databricks as the managed counterpart, AWS deployment later.
Lessons imported from the consulting pipeline (GAB): contract-first governance and declared-versus-hand-written infra drift checks.

## Principles to keep

1. Estimate before choosing a layout (objects per run, file size, disk type).
2. One owner per resource (Terraform or DABs; seeder or mutator).
3. Fail loudly; a green run proves nothing without a check on the output.
4. Every change that matters is versioned and committed the same day.
