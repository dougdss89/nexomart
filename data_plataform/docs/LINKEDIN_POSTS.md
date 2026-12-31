# LinkedIn posts: design patterns series and idea backlog

Working file. Post bodies are in Portuguese (the publishing language); the rest is in English.
Rules from `docs/CONTENT_STRATEGY.md`: long text, no external link in the post, one question at the end.

Sources: `data_plataform` (Spark, seeders, infra), `dev_platform` (Databricks, DABs, Terraform),
`sparkdeveloper` (Spark study project).

Status legend: DRAFT = text written, not published. IDEA = only a hook. DONE = already posted.

---

## NexoMart series: publishing order

Set on 2026-12-31. 35 posts, three per week (Tuesday, Thursday, Friday). The order follows the project
history: each post depends only on what earlier posts explained. Numbers come from `daily.md` and the
project measurements. The Databricks (`dev_platform`), `sparkdeveloper` and NexoBank ideas are left out.

### Block 1: The project

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 1 | - | Construí uma plataforma de dados alimentada por dados sujos, de propósito | 31 tables, 7 domains, about 1 billion rows (PostgreSQL planner estimate) | DONE |
| 2 | 2027-01-05 | Em 2023 era só dbt em cima de um SQL Server. Em 2026 virou um lakehouse | AdventureWorks + dbt, then WideWorldImporters + Spark, Airflow and Hadoop, then NexoMart | DRAFT |
| 3 | 2027-01-07 | O Airflow estava verde. A tabela nunca existiu | `dim_customer`: the script swallowed the exception and exited 0 (AdventureWorks pipeline) | IDEA |
| 4 | 2027-01-08 | Fui e voltei entre Iceberg e Delta até escrever a decisão | The format was chosen by feel until Delta-only was written down | IDEA |
| 5 | 2027-01-12 | Toda tabela nova segue os mesmos 5 passos | Model, schema, seeder, 3-layer API, Airflow | IDEA |

### Block 2: Synthetic data and chaos

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 6 | 2027-01-14 | Por que eu injeto de 5 a 10% de erro nos meus dados | Without documentation per table, nobody can tell a bug from a scenario | IDEA |
| 7 | 2027-01-15 | Com 2 linhas passou. Com volume real, quebrou | asyncpg limit of 32,767 parameters; 18-char CNPJ in `varchar(15)` | IDEA |
| 8 | 2027-01-19 | Uma anomalia falsa derrubou o lote inteiro | A chaos value must still be valid for the database | IDEA |
| 9 | 2027-01-21 | Colunas aleatórias não servem para segmentar cliente | Metrics derived from one latent engagement level | IDEA |
| 10 | 2027-01-22 | O funcionário no Japão ganhava quase nada | Only the currency label changed; 226,341 salaries converted | IDEA |

### Block 3: Postgres and infra

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 11 | 2027-01-26 | Meu Postgres "perdeu" 140 GB | Started with the disk unmounted and ran `initdb`; sentinel file in the entrypoint | IDEA |
| 12 | 2027-01-28 | Meu tuning sumiu quando recriei o container | Manual changes must become versioned config | IDEA |
| 13 | 2027-01-29 | Um script desfez o particionamento de 5 tabelas | `create_all` only rebuilt plain tables | IDEA |
| 14 | 2027-02-02 | Apaguei o pai e deixei os filhos órfãos, sem nenhum erro | Hard delete on customers and purchase headers | IDEA |
| 15 | 2027-02-04 | Culpei o Docker e o WSL. Era o disco USB | The answer was in the Windows log (Ntfs Event 141) | IDEA |

### Block 4: Incremental ingestion

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 16 | 2027-02-05 | O `chunksize` do pandas não faz streaming | OOM at the 6 GB limit; named cursor stays at 1.2 to 1.5 GB | IDEA |
| 17 | 2027-02-09 | Como leio só o que mudou | Watermark on `COALESCE(updated_at, created_at)` | IDEA |
| 18 | 2027-02-11 | Criei histórico desde 2020 sem quebrar a ingestão | `updated_at = now()` is mandatory; 33.8M rows re-landed | IDEA |
| 19 | 2027-02-12 | Apagar dados com 45 dias só é seguro por um motivo | Ingestion never reads behind the watermark | IDEA |
| 20 | 2027-02-16 | Liberei 381 GB e o disco não diminuiu | A VHDX only shrinks with offline compaction: 601 to 425 GB | IDEA |

### Block 5: Small files (mini-series)

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 21 | 2027-02-18 | Tasks de até 160 segundos lendo 0 bytes | The time was folder listing on an HDD | IDEA |
| 22 | 2027-02-19 | A chave de partição que escolhi gerou milhões de arquivos | About 5k objects per run down to 18 with load-date folders | IDEA |
| 23 | 2027-02-23 | Dobrei os workers e ficou quase 4 vezes mais lento | 4 workers 4.9 obj/s, 8 workers about 1.3 obj/s (seek contention) | IDEA |
| 24 | 2027-02-25 | 8,6 milhões de objetos viraram 30 mil | 8,681,624 objects into 30,265 files, 5 d 11 h, 0 failures | IDEA |
| 25 | 2027-02-26 | O Spark não precisa listar o bucket | A manifest tells it which files are new | IDEA |

### Block 6: Spark

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 26 | 2027-03-02 | O que quebrou ao migrar para o Spark 4.1 | ANSI off, jars baked into the image instead of Ivy, permissions | IDEA |
| 27 | 2027-03-04 | Meu pipeline troca peças, não `if/else` | Strategy + Decorator. The draft below shows `dev_platform` code: adapt it to `data_plataform` | IDEA |
| 28 | 2027-03-05 | Um grupo de transformações que age como uma | Composite. The draft below says 12 steps; Silver `customer` has 11 today | DRAFT |
| 29 | 2027-03-09 | Inferir o schema de um JSON derrubou o driver | `collect_list` over 15M rows; fixed DDL solved it | IDEA |
| 30 | 2027-03-11 | Liguei o `optimizeWrite` e nada aconteceu | Passed as an option it is a silent no-op; it must go through `spark_conf` | IDEA |

### Block 7: Types, history and simplification

| # | Date | Hook | Key fact | Status |
|---|---|---|---|---|
| 31 | 2027-03-12 | Um NULL transformou meu inteiro em DOUBLE | pandas typed each chunk by its values | IDEA |
| 32 | 2027-03-16 | Troquei o leitor e cortei metade do tempo e da memória | ADBC + pyarrow, 500k orders: 9.49 s to 4.42 s, 2,028 to 947 MB | IDEA |
| 33 | 2027-03-18 | Um índice deixava meu backfill 7 vezes mais lento | 191M events; 3,900 to 27,700 events/s without the GIN index | IDEA |
| 34 | 2027-03-19 | SCD tipo 2 em um único MERGE | `DeltaMergeHistory` with a deterministic surrogate key | IDEA |
| 35 | 2027-03-23 | Removi o Trino e o Unity Catalog. Nada quebrou | Nothing depended on them | IDEA |

### NexoMart post 2: from dbt to a lakehouse (DRAFT)

```
Em 2023, meu projeto de dados era só dbt em cima de um SQL Server.
Hoje é um lakehouse com Spark, Delta Lake e Airflow.

É o mesmo repositório. O caminho não foi reto.

Primeiro veio o AdventureWorks no SQL Server.
Puro dbt: dimensões e fatos em SQL, sem Spark.

Depois comecei a esboçar o WideWorldImporters.
Aí entraram o Spark, o Airflow e o Hadoop.

Em 2025, o AdventureWorks já rodava em Spark, com tabelas Iceberg.
O MinIO entrou e o Hadoop saiu.

Em 2026, troquei as bases de exemplo por um banco que eu mesmo gero: o NexoMart.
São 31 tabelas em 7 domínios, com erros colocados de propósito.

Essa última troca foi a que mais me ensinou.
Base de exemplo é limpa e parada.
O NexoMart recebe dados novos a cada rodada e chega sujo.

Foi aí que apareceram os problemas que um dataset pronto não mostra:
- ler só o que mudou
- tipos que variam de um arquivo para outro
- milhões de arquivos pequenos

Se eu começasse hoje, trocaria o dataset pronto muito antes.

Seu projeto de estudo usa dados prontos ou dados que você gera?
```

---

## 1. Design patterns series

### Order

| # | Pattern | Status | Code to show |
|---|---|---|---|
| 1 | Strategy | DRAFT | `dev_platform/core/common/pipeline.py` |
| 2 | Factory | DRAFT | `dev_platform/domains/customer/pipeline.py` |
| 3 | Composite | DRAFT | `data_plataform/spark/src/common/transformer.py`, `domains/person/silver/customer.py` |
| 4 | Template Method | IDEA | `Pipeline.run`: fixed order read, transform, write |
| 5 | Decorator | IDEA | `Logging*` wrappers (reader, transformer, writer) |
| 6 | Dependency injection | IDEA | Reader/Writer passed in the constructor |

### What is actually in the code (keep posts accurate)

- **Strategy:** `Pipeline` receives a `BaseReader`, a `list[BaseTransformer]` and a `BaseWriter`.
- **Factory:** it is a *simple factory* (a function), not the GoF Factory Method. Say so in the post.
- **Composite:** `CompositeTransformer` is defined in `dev_platform`, but its factories pass a plain list.
  The real use is in `data_plataform` (Silver `customer`, Bronze jobs, Gold `customer`).
  Nested composites are not used yet.

### Post 1: Strategy (DRAFT)

```
Meu pipeline tem um motor só. O que muda é o que eu encaixo nele.

No meu projeto Databricks, toda tabela passa pelo mesmo método:
ler -> transformar -> gravar.

O que varia são três peças que eu injeto no construtor:
- um Reader (TableReader ou VolumeParquetReader)
- uma lista de Transformers
- um Writer (TableWriter em append ou TableMergeWriter com MERGE idempotente)

Landing -> raw e raw -> trusted rodam o MESMO Pipeline.
Só mudam as três peças.

Isso é o padrão Strategy: cada peça é uma estratégia que
segue um contrato (BaseReader, BaseTransformer, BaseWriter).
Para mudar o comportamento, eu troco o objeto. Não edito if/else.

O custo é real: mais classes e mais arquivos.
Só compensa quando você tem 3 ou mais variações do mesmo passo.
Com 2, um if resolve.

Você já trocou um if/else gigante por classes? Valeu a pena?
```

### Post 2: Factory (DRAFT)

```
Quem monta o pipeline não é o pipeline. É uma função.

No projeto, cada transição de camada tem uma factory:
- build_customer_raw_ingestion (landing -> raw)
- build_customer_trusted (raw -> trusted)

Cada uma monta UM Pipeline: reader, lista de transformers e writer.
O entrypoint do job fica fino: chama a factory e dá .run().

Adicionar um domínio novo = escrever uma factory nova.
O motor não muda.

Detalhe honesto: isso é uma "simple factory" (uma função),
não o Factory Method do livro do GoF. Eu não preciso de hierarquia
de classes para isso, e não inventei uma.

Duas coisas que aprendi montando a lista de transformers:
1. A ORDEM é decisão de projeto. Cast antes de normalizar.
   Dedup antes de dropar as colunas, porque a coluna de desempate
   (inserted_date) ainda precisa existir.
2. Dá para testar a montagem sem ler nenhum dado: o teste confere
   que a factory entregou o reader, o writer e os transformers certos.

Como você decide onde termina a factory e começa o job?
```

### Post 3: Composite (DRAFT)

```
Um grupo de transformações que se comporta como UMA transformação.

No meu pipeline Spark, todo passo implementa o mesmo contrato:
transform(df) -> df.

O CompositeTransformer também implementa esse contrato,
mas por dentro guarda uma lista de outros transformers e roda em sequência.

Resultado: para quem chama, um passo e um grupo de 12 passos são iguais.
- posso aninhar grupos dentro de grupos
- posso envolver o grupo inteiro com um LoggingTransformer
- posso reaproveitar um bloco ("normalizar nomes") em vários domínios

No Silver de customer, são 12 passos encadeados:
KeepLatest, ParseJson, Flatten, NormalizeGender, NormalizeToTimestamp...
cada um embrulhado em logging.

Isso é o padrão Composite: o grupo e a peça têm o mesmo contrato.

Ainda não aninhei grupos de verdade no projeto. Hoje ele serve
para ter um único objeto "transformação" na entrada do Pipeline.
Esse é o próximo refactor.

Onde você já usou "grupo que age como peça"?
```

### Check before publishing

- [ ] `build_customer_trusted` has `NormalizeString` listed twice in a row. Remove the duplicate before showing the code.
- [ ] Confirm the "12 steps" count in Silver `customer` on the day of publishing.
- [ ] No credentials, disk paths or Windows username in screenshots.
- [ ] Per the strategy doc: publish on Medium first, wait about 3 days, then share on LinkedIn.

---

## 2. Idea backlog (hooks only)

### A. Mistakes and lessons (highest reach)
1. Airflow green, table never written: the script swallowed the exception and exited 0 (`dim_customer`).
2. Postgres "lost" 140 GB: it started with the disk unmounted and ran `initdb` on an empty directory. A sentinel file in the entrypoint fixed it.
3. Hours blaming Docker/WSL, but the USB disk was failing writes (Ntfs Event 141).
4. `pandas chunksize` does not stream: OOM in the worker. A named server-side cursor fixed it.
5. A fix applied by hand and lost on container recreate (Postgres tuning, `make stage`).

### B. Architecture decisions
1. Why Delta-only: Iceberg to Delta and back twice, until the decision was written down.
2. Removing Unity Catalog OSS: nothing really depended on it, the catalog is the Hive Metastore.
3. 45-day retention is safe only because ingestion never reads behind the watermark.
4. Reader, Writer and Transformer with Decorator and Composite in Spark.
5. Jars baked into the image instead of Ivy (Spark 4.1 upgrade).

### C. Synthetic data and chaos engineering
1. Dirty data on purpose: 5 to 10% anomalies, documented per table.
2. A chaos anomaly that violates a constraint kills the whole batch.
3. Customer metrics derived from a latent engagement level.
4. `created_at` spread from 2020 to now, with `updated_at = now()` mandatory.
5. Bugs that only appear at real volume (asyncpg 32,767 parameter limit, CNPJ overflow).

### D. Spark and ingestion
1. Incremental ingestion with a watermark.
2. Upgrade to Spark 4.1.1 and Delta 4.1: ANSI off on purpose, DataFlint `spark4`, Ivy permission error.
3. Iceberg vectorised reader SIGSEGV, fixed by a table property.
4. A hardcoded 12g executor on an 8g worker.
5. About 69k small files after a re-land.

### E. Local infra
1. 381 GB freed: partition retention, `fstrim` and nightly `Optimize-VHD` (VHDX 601 to 425 GB).
2. One table with about 800x normal volume (276M rows per month).
3. The recurring WSL popup: a detached process does not survive, only a foreground session does.
4. Bind mounts on a late-attached disk (`make stage`).
5. Identify a disk by ext4 UUID, never by `sdX`.

### F. `sparkdeveloper` (study and career)
1. A 7-module Spark study plan: architecture, SQL, DataFrame, tuning, streaming, Spark Connect, pandas API.
2. Spark Connect in practice.
3. A local Spark 4.1.1 cluster with 2 workers (the host driver needs `host.docker.internal`).
4. Heavy jobs on purpose to train skew and shuffle tuning.
5. Databricks (Autoloader, Lakeflow) versus the local open-source stack.

### G. Project overview
1. From AdventureWorks in 2023 to a lakehouse in 2026.
2. NexoMart and NexoBank: the marketplace and financial expansion (requirements only).
3. An engineering diary (`daily.md`): documenting what went wrong.

### H. Databricks project (`dev_platform`)
1. Almost destroyed prod with Terraform: the plan showed 5 destroys (`var.catalog` default `advworks_dev` against a `advworks_prd` state). Stopped before apply; fixed with `terraform.workspace` and `locals`.
2. Terraform and DABs: one resource, one owner (schemas and grants vs jobs and wheel).
3. Renaming a job in prod without recreating it: `bundle deployment bind/unbind`.
4. Serverless rejects session configs: `autoMerge` became `.withSchemaEvolution()`; with ANSI on, use `try_cast`.
5. The test passed and the transformer did nothing: a wrong-case column name, silently dropped by `ColumnValidator`.
6. Genie Space managed as code.
7. `MODIFY` does not imply `SELECT` in Unity Catalog.
8. A seed job that ships `PAUSED` to control cost.
9. Liquid clustering on the MERGE key.
10. CI/CD with a service principal (repository secrets vs environment secrets).
