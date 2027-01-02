# LinkedIn posts: design patterns series and idea backlog

Working file. Post bodies are in Portuguese (the publishing language); the rest is in English.
Rules from `docs/CONTENT_STRATEGY.md`: long text, no external link in the post, one question at the end.

Sources: `data_plataform` (Spark, seeders, infra), `dev_platform` (Databricks, DABs, Terraform),
`sparkdeveloper` (Spark study project).

Status legend: DRAFT = text written, not published. IDEA = only a hook.

---

## 1. Design patterns series

### Order

| # | Pattern | Status | Code to show |
|---|---|---|---|
| 0 | Introduction | DRAFT | `data_plataform/spark/src/common/writer.py`, `transformer.py` |
| 1 | Strategy | DRAFT | `data_plataform/spark/src/common/reader.py`, `writer.py`, `domains/marketing/silver/marketingcampaign.py` |
| 2 | Factory | DRAFT | `data_plataform/spark/src/domains/person/silver/seller.py`, `tests/spark_silver/test_seller_silver.py` |
| 3 | Composite | DRAFT | `data_plataform/spark/src/common/transformer.py`, `domains/person/silver/customer.py` |
| 4 | Template Method | IDEA | `Pipeline.run`: fixed order read, transform, write |
| 5 | Decorator | IDEA | `Logging*` wrappers (reader, transformer, writer) |
| 6 | Dependency injection | IDEA | Reader/Writer passed in the constructor |

### What is actually in the code (keep posts accurate)

- **Strategy:** in `data_plataform` (NexoMart), every domain function runs `read -> transform -> write` using `BaseReader`, `BaseTransformer` and `TableWriter` (`DeltaMergeHistory` in `marketing` Silver; `DeltaTableWriter(mode="overwrite")` in Gold `customer`). (There is no `Pipeline` class in `data_plataform`; that class lives in `dev_platform`.)
- **Factory:** in `data_plataform`, `build_seller_silver_transformer() -> BaseTransformer` in `person/silver/seller.py` is a *simple factory* (a function returning the 12-step `CompositeTransformer`), tested in isolation in `tests/spark_silver/test_seller_silver.py`. Not the GoF Factory Method; most other domain files (including `person/silver/customer.py`) still assemble inline. Say both in the post.
- **Composite:** `CompositeTransformer` is defined in `dev_platform`, but its factories pass a plain list.
  The real use is in `data_plataform` (Silver `customer`, Bronze jobs, Gold `customer`).
  Nested composites are not used yet.

### Post 0: Introduction (DRAFT)

```
Padrões de projeto quase não aparecem em conversas de engenharia de dados — ao contrário do que acontece na engenharia de software.

Ainda assim, decidi mergulhar no tema nos meus estudos. E entender Design Patterns tem mudado a forma como construo pipelines: código mais limpo, reutilizável e fácil de ajustar.

Junto com o princípio da responsabilidade única, cada transformação cumpre uma — e somente uma — tarefa. Se preciso normalizar uma data, sei que já tenho uma transformação específica para isso, pronta para ser reaproveitada em qualquer pipeline.

Como tenho utilizado isso no meu projeto NexoMart?

Organizei a base do Spark em duas pastas principais: common e transformers.

A pasta common guarda os contratos-base do projeto (BaseReader, TableWriter e BaseTransformer) e também os readers e writers concretos, que são poucos.

Cada reader implementa uma forma de leitura, e cada writer, uma forma de escrita — do append simples ao DeltaMergeWriter (upsert) e ao DeltaMergeHistory, que grava tabelas com SCD-2 no Lakehouse: quando um atributo muda, ele fecha a versão antiga e insere a nova, sem perder o histórico.

Já para as transformações, a common entrega apenas o contrato (BaseTransformer), sem regras de negócio. As mais de 20 transformações concretas ficam separadas na pasta transformers, e todas herdam desse contrato.

Como todas assinam esse contrato, posso encaixar, ordenar ou trocar etapas sem reescrever meu pipeline.

Para o futuro, quero estender essa ideia para os entrypoints e, quem sabe, para as DAGs do Airflow — mas isso fica para outro momento.

No próximo post, vou falar sobre o padrão Strategy e como tenho utilizado esse conceito nos meus projetos.

Você costuma aplicar padrões de projeto nos seus pipelines de dados ou acha que adiciona complexidade demais?
```

### Post 1: Strategy (DRAFT)

```
Meus pipelines seguem sempre a mesma estrutura, sem que eu precise reescrever fluxo a cada tabela nova.

Continuando meus estudos sobre Design Patterns, um dos primeiros padrões que apliquei — por se encaixar muito bem no NexoMart — foi o Strategy.

De forma resumida, o Strategy padroniza o contrato de chamada entre classes diferentes, tornando-as intercambiáveis. Quem chama sabe o que pedir, sem precisar saber como cada classe executa a regra por dentro.

Por exemplo: tenho uma classe-base chamada BaseReader e, a partir dela, toda implementação de leitura precisa "assinar" esse contrato para existir.

No NexoMart, estruturei três contratos principais:
- BaseReader (ParquetLandingReader, DeltaTableReader)
- TableWriter (DeltaTableWriter, DeltaMergeWriter, DeltaMergeHistory)
- BaseTransformer (para transformações de dados e regras de negócio)

Da ingestão da Landing para a Bronze (dados AS-IS) até a Gold, todo processo segue o mesmo desenho: ler, transformar e escrever. O que muda são as peças que encaixo em cada etapa.

Na Silver de marketingcampaign, por exemplo, utilizei a estratégia de SCD-2 com o DeltaMergeHistory. Já na Gold de customer, onde preciso regravar a tabela em overwrite, utilizo o DeltaTableWriter. Percebe que mudo apenas a classe? Todo o código já está criado, apenas reaproveito.

E, se eu quiser mudar o comportamento, não preciso de if/else dentro de uma função. Troco a classe e o processo segue.

Por outro lado, nem tudo são flores: agora tenho mais arquivos e mais classes para gerenciar. Além disso, qualquer alteração na assinatura de um contrato — ou em uma classe compartilhada — exige cuidado redobrado, pois pode impactar diversos processos.

Se você tem mais de duas variações do mesmo passo, como tenho aqui nos Writers e nos Transformers, vale a pena pensar em adotar esse padrão no seu projeto.

E você, já conhecia o Strategy ou já aplicou algo parecido em algum projeto?
```

### Post 2: Factory (DRAFT)

```
Na Silver de seller, a função que roda o processo não sabe quais transformações existem. Ela só pede o conjunto pronto.

Continuando a série sobre Design Patterns no NexoMart: no post anterior falei do Strategy, em que troco as peças sem mexer no fluxo. Faltou uma pergunta: quem monta essas peças?

Para resolver isso, adaptei a ideia de Factory — separando quem monta os objetos de quem executa o pipeline.

No NexoMart, cada transição de camada tem um peso diferente:
- Landing → Bronze: leitura incremental e aplicação de metadados/auditoria.
- Bronze → Silver: limpeza, abertura de JSON, tipagem e regras específicas da tabela.

Onde o fluxo é simples, como na Bronze, mantive tudo em um único bloco dentro da própria função de ingestão, sem criar abstração à toa.

Já onde a montagem cresceu, separei as responsabilidades. Na Silver de seller, por exemplo, são 12 transformações em sequência: criei a função build_seller_silver_transformer, que instancia cada classe na ordem certa e devolve o conjunto pronto atrás do contrato BaseTransformer.

Com isso, minha função de ingestão ficou enxuta: lê, chama a factory, transforma e escreve — sem conhecer os detalhes de cada transformação.

O que ganhei com isso:
- A ordem das etapas fica em um lugar só. E ela importa: preciso abrir o JSON antes de explodir e achatar o endereço que está dentro dele.
- Consigo testar todas as 12 transformações com um DataFrame pequeno em memória, sem depender de Delta ou MinIO.

Um detalhe: isso é uma "simple factory", ou seja, uma função que cria e devolve um objeto. Não é o Factory Method clássico do GoF, que usa herança. Para o meu caso, uma função resolve.

E nem tudo está assim ainda. Na Silver de customer, por exemplo, a montagem continua dentro da própria função de ingestão. Funciona, mas não consigo testar as transformações separadas da leitura e da escrita como faço em seller.

No próximo post, falo sobre o Composite, que faz essas 12 etapas se comportarem como uma só.

E você, separa a montagem do pipeline da execução ou deixa tudo na mesma função?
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
