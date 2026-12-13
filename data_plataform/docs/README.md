# Documentation index

Organised by sector. Start with the one that matches what you are doing. Chronology (what happened and when) is in [`../daily.md`](../daily.md);
the Databricks project keeps its own `daily.md` in the workspace folder `/Users/egcpdata@gmail.com/dev_platform`.

| Sector | Open this when you | Start at |
|---|---|---|
| 01 Data modelling | touch tables or relations, read the ER model, chaos rules, contracts, gold design | [01-modelagem-dados](01-modelagem-dados/README.md) |
| 02 Software engineering | write or change code: seeders, API layers, tests, CI (files numbered in build order) | [02-engenharia-software](02-engenharia-software/README.md) |
| 03 Platform | need to know what runs where | [03-plataforma](03-plataforma/README.md) |
| 04 Processing | work on ingestion, Spark, Delta, Databricks pipelines | [04-processamento](04-processamento/README.md) |
| 05 Infra | touch Docker, disks, WSL, Terraform, DABs, CI/CD | [05-infra](05-infra/README.md) |
| 06 Errors and solutions | see an error and want to know if it happened before | [ERROS_E_SOLUCOES](06-erros-e-solucoes/ERROS_E_SOLUCOES.md) |
| 07 Next steps | want the next small thing to do | [07-proximos-passos](07-proximos-passos/README.md) |
| 08 Roadmap | want the direction (releases, both tracks) | [ROADMAP](08-roadmap/ROADMAP.md) |
| 09 Content and study | work on channel, posts, study plan (not platform code) | [09-conteudo-e-estudos](09-conteudo-e-estudos/) |

Support folders: [assets](assets/) (diagrams, media), [_archive](_archive/) (superseded or obsolete files, kept for history).

## Where each original file went

| Sector | Files |
|---|---|
| 01 | nexomart_requisitos, CHAOS_DOCUMENTATION (plus the new ER_MODEL) |
| 02 | create_pipeline_schema, walkthrough, MIGRATION_GUIDE, DYNAMIC_RANDOMIZATION_GUIDE, CICD_SETUP, SEEDER_MICROBATCHING (now prefixed 01_ to 06_) |
| 03 | AIRFLOW, MINIO |
| 04 | INGESTION_INCREMENTAL |
| 06 | INCIDENTS, MUTATOR_DAG_FIXES |
| 08 | ENGINEERING_DEBATE_AND_ROADMAP, AI_ML_ROADMAP, LESSONS_LEARNED_GAB_DATAOPS |
| 09 | CONTENT_STRATEGY, LINKEDIN_POSTS, BOOK_CLUB_DDD_TRACK, BOOK_CLUB_T1_SCRIPT, READING_SCHEDULE, STUDY_PLANNER, CYCLE_01_SCHEDULE, content_medium_youtube, ASKBDESK_RETROSPECTIVA_PROFISSIONAL |
| assets | diagram scripts (`diagram.py`, `api_architecture_diagram.py`, `er_diagram.py`) and the ER image; the 4 old architecture PNGs were deleted on purpose, `seeder_flow.html`, `media/` |
| _archive | ESTRATEGIA_CONSOLIDADA_CONTEUDO and CICLO_01_CRONOGRAMA (Portuguese originals of the English files), task.md, claude-octopus.local.md, an unnamed screenshot |

New in this reorganisation: the READMEs of sectors 01 to 05 and 07, `ER_MODEL.md`, `ERROS_E_SOLUCOES.md`, `ROADMAP.md`.
