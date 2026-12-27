<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:0d1117,50:1a1a2e,100:1f3b73&height=200&section=header&text=NexoMart&fontSize=56&fontColor=e6edf3&animation=fadeIn&fontAlignY=36&desc=A%20data%20platform%20fed%20by%20messy%20data%2C%20on%20purpose&descSize=18&descAlignY=57&descColor=8b949e" width="100%" alt="NexoMart: a data platform fed by messy data, on purpose"/>

<a href="#architecture"><img src="https://readme-typing-svg.demolab.com?font=JetBrains+Mono&weight=500&size=19&duration=3200&pause=900&color=58A6FF&center=true&vCenter=true&width=640&lines=From+OLTP+to+Delta+Lake%2C+all+on+Docker;Incremental+ingestion+driven+by+watermarks;Bronze%2C+Silver+and+Gold+with+PySpark;Broken+data+in%2C+trusted+tables+out" alt="From OLTP to Delta Lake, all on Docker"/></a>

</div>

NexoMart is a fictional Brazilian marketplace with a real data platform behind it. It generates a live
transactional workload with deliberate errors, then moves it from PostgreSQL to clean Delta tables.
Everything runs locally on Docker, with no proprietary cloud.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/numbers-dark.svg">
  <img src=".github/assets/numbers-light.svg" width="100%" alt="About 1 billion rows, 31 tables in 7 domains, 13 tables in Bronze and Silver, 3 Gold profiles, 5 to 10% injected bad data"/>
</picture>

<sub>Development environment, December 2026. The row count is the PostgreSQL planner's estimate.</sub>

## Architecture

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/assets/architecture-dark.svg">
  <img src=".github/assets/architecture-light.svg" width="100%" alt="Seeders fill PostgreSQL, the ingestion lands Parquet in MinIO, Spark builds Bronze, Silver and Gold Delta tables cataloged by the Hive Metastore. Airflow orchestrates every stage. The Spark Thrift Server that will serve Power BI is planned."/>
</picture>

1. **Seed.** Airflow runs the seeders, which insert orders, customers, campaigns and stock movements with valid foreign keys and 5 to 10% bad data.
2. **Ingest.** Each table is read from its last watermark over ADBC and lands as Parquet. Column types come from the PostgreSQL catalog, so a file's schema never depends on its rows.
3. **Bronze.** Spark appends the new files as they landed, plus audit and lineage columns. A manifest tells it which files are new, so a regular run does not list the bucket.
4. **Silver.** Rows are parsed, typed and deduplicated, then merged by key. Tables that need history keep it as SCD type 2.
5. **Gold.** Business rules build one profile per customer, seller and employee: segment, lifecycle, value, tenure and pay.
6. **Serve (planned).** Power BI will read Gold through the Spark Thrift Server, with no extra copy of the data.

## What makes it interesting

| Topic | How NexoMart handles it |
|---|---|
| **Chaos by design** | Invalid CPFs, fake phones, duplicates, negative stock and orders that never ship are injected on purpose, so cleaning and fraud rules have something real to catch |
| **Incremental end to end** | Watermark per table, a manifest of landed files, and compaction of small files |
| **Data contracts** | YAML contracts are checked against the Pydantic schemas, the SQLAlchemy models and the live database before each seeder run |
| **Large tables** | Seven PostgreSQL tables are natively partitioned |
| **Reusable Spark code** | Readers, transformers and writers are small classes that each job combines |

## Where each layer stands

| Domain | Landing | Bronze | Silver | Gold |
|---|:---:|:---:|:---:|:---:|
| `person` | done | done | done | customer, seller |
| `humanresources` | done | done | done | employee |
| `marketing` | done | done | done | next |
| `product` | done | next | planned | planned |
| `sales` | done | planned | planned | planned |
| `purchasing` | done | planned | planned | planned |
| `warehouse` | done | planned | planned | planned |

The project is released in stages: `main` holds what is ready, and `devbranch` is where new work lands first.

## Stack

<p align="center">
  <img src="https://skillicons.dev/icons?i=python,postgres,fastapi,docker,redis,bash,git,linux&perline=8" alt="Python, PostgreSQL, FastAPI, Docker, Redis, Bash, Git and Linux"/>
</p>

<p align="center">
  <b>Apache Spark 4.1</b> · <b>Delta Lake 4.1</b> · <b>Apache Airflow</b> · <b>Hive Metastore</b> · <b>MinIO</b>
</p>

## Quick start

You need Docker with Compose v2, Make, and Python 3.12+ with [uv](https://github.com/astral-sh/uv).

```bash
git clone https://github.com/dougdss89/nexomart.git
cd nexomart/data_plataform

cp configs/secrets.env.example configs/secrets.env   # then edit with your own values

make up-postgres
make up-minio
make up-airflow
make up-dbapi
```

Setup details, layout and the full roadmap are in the [platform README](data_plataform/README.md).

## Next steps

- Bronze for `product`, then `sales`, `purchasing` and `warehouse`
- Data quality rules with a quarantine for rejected rows
- Dimensions and facts in Gold with dbt
- Spark Thrift Server and Power BI on top of Gold

<div align="center">

<img src="https://capsule-render.vercel.app/api?type=waving&color=0:1f3b73,50:1a1a2e,100:0d1117&height=100&section=footer" width="100%" alt=""/>

<sub>Built by <a href="https://github.com/dougdss89">Douglas Saldanha</a></sub>

</div>
