# Infrastructure

Two environments, two kinds of infra. Local: a Docker stack on WSL2 with dedicated disks. Cloud: the
Databricks project `dev_platform`, built with DABs (workloads) and Terraform (Unity Catalog infra).

Related: [platform overview](../03-plataforma/README.md), [errors catalogue](../06-erros-e-solucoes/ERROS_E_SOLUCOES.md)
(sections 2, 7 and 8).

## 1. Local: Docker stack (project `data_plataform`)

### Layout

- One shared Docker network, `hadoopcluster`. One compose file per service under `<service>/docker-compose.yml`.
- `make setup` (first time: network, volumes, images), `make up` (full stack in dependency order),
  `make down` (data kept), `make clean` (destroys volumes), `make stage` (see disks below), `make logs s=<container>`.
- Service dependency order: Postgres, MinIO, Hive Metastore, Spark, Trino, Airflow, dbapi.

### Zero hardcode configuration

One source of truth: `configs/secrets.env`, mirrored in `secrets.env.example`. Three substitution mechanisms:

| File type | Mechanism |
|---|---|
| `*/docker-compose.yml` | `${VAR}`; the Makefile exports `secrets.env` before `docker compose up` |
| `trino/catalog/*.properties` | `${ENV:VAR}` (Trino syntax) |
| `spark-defaults.conf`, Hive XML | Edit the `.template`, then `make generate-confs` (`envsubst`); never edit the generated file |

`hive/conf/hive-site.xml` and `nessie/application.properties` (dead code) have no template; do not assume they accept `${VAR}`.

### Disks and WSL (the fragile part)

- Postgres on its own SSD (L:), MinIO on another disk (F:, HDD). The split means one disk failure does not take both down.
  It also means MinIO cannot move to SSD while Postgres holds it.
- Disks are attached late with `wsl --mount`, and the attach is lost whenever the WSL VM restarts.
- Guards, in order of how they were learned:
  1. `make check-minio-disk` and `make check-postgres-disk` stop `make up` when the disk is missing.
  2. Sentinel file `.nexomart_real_disk` checked in the container entrypoint (guards in `make` do not protect `docker compose up`).
  3. `make stage` rebuilds the `docker-desktop-bind-mounts/<distro>/<sha256(source_path)>` re-exports for late disks.
  4. `pg-maintenance.ps1` has four guards: abort compaction if the disk is still mounted, do not recreate Postgres if the remount failed,
     no false "done OK", and the mount task logs to a file.
- Identify the disk by ext4 UUID (`f1977b24...`), never by `sdX`.
- `KeepAliveWSL` scheduled task keeps the VM awake with a foreground `sleep infinity` (a detached process does not survive in WSL).
- Nightly maintenance at 21:00 (`pg-maintenance.ps1`): 45-day partition retention, `fstrim`, stop Postgres, unmount, `Optimize-VHD`, remount.
  Retention alone stops growth; only offline compaction shrinks a dynamic VHDX. Retention is safe only because ingestion never reads behind the watermark.
- Never `docker restart` a container that uses WSL bind mounts: `docker rm -f` and recreate.

### Postgres tuning

GUCs live in the compose `command:` driven by `PG_*` variables. `fsync=off` and `full_page_writes=off` are accepted on purpose because the
data is synthetic; never copy them to real data. Partitioning of 5 tables lives in `configs/postgresql/migrations/00x`
(re-run after any `create_tables.py`). Details: `configs/postgresql/README.md`.

### Spark cluster sizing

Budget 24 cores and 54 GB. `spark-worker` 4 cores and 8 GB, scalable to 3 replicas (12 cores and 24 GB). A separate `spark-driver`
container (2 CPU, 6 GB, port 4040) runs `spark-submit`; `SparkDriverSubmitOperator` reaches it with `docker exec` through the Docker socket
(`DOCKER_SOCK_GID` in `secrets.env`; this gives `airflow_worker` control of the host Docker daemon, a known trade-off).
MinIO memory 6 GB.

### Open items

- The `make stage` fix and the `pg-maintenance.ps1` guards were not committed when last checked (2026-10-25). Verify with `git log`.
- Postgres partitioning durability check (`pg_class.relkind`) is still on the release checklist.

## 2. Cloud: Databricks `dev_platform`

Source: workspace folder `/Users/egcpdata@gmail.com/dev_platform` (Git repo; bundle name `advworks_project`).

### Ownership split

| Owner | Manages |
|---|---|
| Terraform (`infra/`) | Catalog, schemas `raw`/`trusted`/`enriched`, landing volume (prd only), service principal grants |
| DABs (`databricks.yml`) | Jobs, orchestrators, the Python wheel |

A resource is managed by exactly one of them.

### Environments

| | dev | prd |
|---|---|---|
| Workspace | `dbc-31b4ebc3-548d` (CLI profile `doug`; the bundle target uses profile `community`, same host) | `dbc-ea2c3f22-c40e` (own account; CLI profile `prd`) |
| Catalog | `advworks_dev` | `advworks` |
| Job prefix | `DEV_` (schedules paused) | `PRD_` |
| Auth | CLI profile | Service principal `sp_databricks_bundle_prd` (OAuth M2M) |
| Landing | Volume `example.raw.landing_data` | Delta Sharing catalog `landing_from_dev` (read-only), `landing_catalog` variable |

The dev target does not use `mode: development` because that mode needs the username in `name_prefix`; pause and prefix are set through `presets`.

### Bundle layout

`databricks.yml` is minimal and includes `conf/variables.yml`, `conf/tags.yml`, `conf/targets/*.yml`, `resources/*.yml` and explicit globs
`jobs/*.yml`, `jobs/*/*.yml`, `jobs/*/*/*.yml` (DABs `**` matches a single level). Jobs are grouped by layer:
`jobs/workflows/{seed,raw,trusted,governance}` plus `jobs/orchestrator/<domain>_orchestrator.job.yml` (seed, then raw, then trusted via `run_job_task` and `depends_on`).
Entry points are declared in `pyproject.toml` and run as `python_wheel_task`; `bundle validate` does not check them.

### Terraform

Local state, one Terraform workspace per environment (`terraform.tfstate.d/`); run `terraform workspace show` before every command.
The prd catalogs were created by SQL (Default Storage cannot create catalogs through the API) and imported, protected by
`ignore_changes = [storage_root]` and `prevent_destroy = true`. Prd plan needs
`-var databricks_profile=prd -var create_landing_volume=true -var sp_application_id=<id>`, and `-var grant_shared_landing=true` for the share.
Use `databricks_grant` (additive) for shared resources; `databricks_grants` is authoritative.

### CI/CD (GitHub Actions)

- CI on pull requests: `bundle validate -t prod` plus `pytest` (vanilla PySpark in an isolated `test` group).
- CD on push to `main`: `bundle deploy -t prod` as the service principal, GitHub environment `prod`.
- Secrets are repository secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`. A push touching `.github/workflows/` needs the `workflow` token scope.
- Planned: `bundle plan` and `terraform plan` in CI.

### Workspace objects (as seen 2026-12-13, read-only)

- Jobs: `DEV_*` for CUSTOMER, SALESPERSON, BUYER, COUNTRYREGION and STATEPROVINCE (seed, raw, trusted, orchestrator), `DEV_APPLY_METADATA`,
  `DEV_SALESORDER_SEED`, plus older unprefixed jobs (`customer_seed`, `raw_customer_ingestion`, `Silver Layer`, `SEEDER_JOB_AUTOLOADER`, test jobs) that predate the rename.
- Pipelines: `Pipeline Gold - Analise Vendas` and `covid19_vaccination_pipeline` (both idle, outside the bundle).
- Catalogs: `advworks`, `advworks_dev`, `advworks_prd`, `example`, `workspace`.
- Profile `pop` points at an Azure workspace (`aguiabranca`); it was not inspected and is not part of `dev_platform`.

### Open items

- Remote backend for the Terraform state.
- `terraform import databricks_catalog.this advworks_dev` in the `default` workspace before the next dev apply.
- Decide the end of the old prod and clean `.databricks/bundle/prod.old-account`; align the CLI version (bundle expects 1.26.0, local is 1.23.0).
- Decide the prd landing (`advworks.raw.landing_data` instead of `example.raw.landing_data`).
- Old unprefixed jobs in the dev workspace: check whether they are orphans of the rename and delete them.
