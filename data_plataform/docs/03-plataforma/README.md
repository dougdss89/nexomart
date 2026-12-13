# Platform

What runs where, and which doc explains each component. Infra details (disks, Terraform, CI/CD) are in [05-infra](../05-infra/README.md).

## 1. Local platform (`data_plataform`, project name NexoMart)

```
dbapi (FastAPI, 3 layers) -> Postgres 'nexomarket_db' (7 schemas, partitioned, 45 d retention)
      ^ seeders (argparse CLI)        | incremental ingestion (watermark)
Airflow (Celery) DAGs  ------------> MinIO 'landing' (Parquet, by load date)
                                       | Spark 4.1.1 + Delta 4.1.0
                                       v
                              Bronze -> Silver -> Gold (Delta, Hive Metastore)
                                                     |
                                                   Trino 483
```

| Component | Role | Doc |
|---|---|---|
| dbapi (FastAPI) | Source of truth for the synthetic OLTP; Repository, Service, Router | [02-engenharia-software](../02-engenharia-software/README.md) |
| Postgres | OLTP, 31 tables, partitioned, retention 45 days; Hive metastore DB | `configs/postgresql/README.md` |
| Airflow 2.9 (Astro Runtime 11.4, CeleryExecutor, Redis) | `nexomart_seeder_dag` (seed, mutate, ingest), ingestion, streaming, person and humanresources DAGs | [AIRFLOW.md](AIRFLOW.md) |
| MinIO | Buckets `landing`, Bronze, Silver, Gold, `quarantine`, Spark event log | [MINIO.md](MINIO.md) |
| Hive Metastore | Only catalog (Unity Catalog OSS was removed 2026-10-03) | README Known Issues 1 and 3 |
| Spark (master, 3 workers, `spark-driver`, History, DataFlint) | Processing | [04-processamento](../04-processamento/README.md) |
| Trino | SQL federation over Delta | README, Trino section |
| dbt | Gold models (planned) | README |
| Data contracts | YAML contracts and drift gate in the seeder DAG | `nexomart_contract/README.md` |

URLs after `make up`: MinIO console 9001, Spark UI 9090, Spark History 18080, Trino 8070, Airflow 8181.

Decisions worth remembering: Delta-only medallion (Iceberg removed); Hive Metastore instead of Unity Catalog OSS; the user will use Databricks' managed
Unity Catalog; legacy `advworks` DAGs are hidden by `airflow/dags/.airflowignore`.

Diagrams: [assets/](../assets/) (the old architecture PNGs were deleted on 2026-12-13 and will be redrawn; `diagram.py` and `api_architecture_diagram.py` still generate the originals).

## 2. Databricks platform (`dev_platform`)

Medallion `raw`, `trusted`, `enriched` over AdventureWorks on Unity Catalog and serverless compute. Two workspaces (dev and prd, separate accounts),
Delta Sharing from dev to prd for landing data, Genie Space per domain, GitHub Actions CI/CD with a service principal.
Layout, environments and ownership split: [05-infra](../05-infra/README.md#2-cloud-databricks-dev_platform). Code and pipeline state:
[04-processamento](../04-processamento/README.md#6-databricks-pipeline-state).

## 3. How the two relate

| Topic | Local | Databricks |
|---|---|---|
| Catalog | Hive Metastore | Unity Catalog |
| Compute | Spark standalone on Docker | Serverless |
| Orchestration | Airflow | Lakeflow jobs |
| Governance | Contracts as YAML, chaos catalogue | Tags taxonomy (`conf/data_tags.yml`), grants as code |
| Data | Synthetic NexoMart (marketplace and bank planned) | AdventureWorks |

The Databricks project is the managed-platform study track; the local one is the open-source track. The roadmap keeps both in view: [08-roadmap](../08-roadmap/ROADMAP.md).
