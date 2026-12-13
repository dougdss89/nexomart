"""
nexomart_seeder_dag — triggers all the standardized dbapi seeders
(dbapi/api/seeder/) in dimensional integrity order: master data ->
dimensions -> facts -> derived.

Each seeder already rolls its own volume and chaos rate on its own when
called without flags (see dbapi/api/utils/cli_common.py and
configs/seeders/config.py) — this DAG only orchestrates the TRIGGER
ORDER, respecting the FKs that each seeder queries via a real select()
against the database before generating data. No fact/derived seeder makes up
customer_id, product_id, category_id, etc.

Once seeding for a run is fully done, the final `trigger_ingestion` task triggers the separate
`nexomart_ingestion_dag` (airflow/dags/nexomart/ingestion/), which lands every table of all 7
schemas into MinIO's nexomart landing zone — seeder -> ingestion, never interleaved with seeding
itself, so each ingestion run reads a stable snapshot.

One chain per tick: seeders -> mutation -> ingestion. Once an hour (the first */10 tick of the
hour; every manual run too) `mutator_gate` lets the `mutation` group run — the CDC-style
UPDATE/soft-DELETE seeders (<table>_mutate.py, formerly the separate hourly
nexomart_mutator_dag) — between the seeders and the ingestion trigger. That keeps a single
writer at a time (seeders and mutators never overlap), a single ingestion run per tick, and a
snapshot where an order's new status and its ordereventlog event are both committed. A mutator
failure does not block ingestion (`mutation_done` runs on all_done); a seeder failure still does.

This auto-trigger was removed 2026-09-04 and reinstated the same day once the actual problem was
fixed. It originally ran `wait_for_completion=False` (fire-and-forget on every 15-min run
regardless of whether the *previous* ingestion run had finished) while ingestion itself re-read
every table in full on every run — a one-time full backfill measured that day took 1-2+ hours
per heavy schema, so triggers stacked up in the queue behind each other, adding to exactly the
I/O/memory contention this whole file's seeder-side fixes were about. The real fix was making
ingestion incremental (watermark-based, see docs/04-processamento/INGESTION_INCREMENTAL.md) plus two real
performance bugs found and fixed in `ingestion_common.py` (a MinIO client with no timeout, and a
psycopg2 JSONB decode/re-encode round-trip) — with those in place, a normal 15-min ingestion run
only reads what changed and finishes in seconds, not hours. `wait_for_completion=True` this time
(the previous version's docstring claimed this but the code actually said `False` — part of how
the stacking went unnoticed): this DAG run's own success/failure now genuinely reflects whether
ingestion landed cleanly, and `max_active_runs=1` on both DAGs means the next seeder tick can't
start seeding again until this run's ingestion has actually finished, so there's no longer a way
for runs to stack up behind each other.

The seeders run in an isolated venv via `uv run --project /dockervol`, mounted read-only in the
airflow-worker container (see airflow/dockerfile and airflow/docker-compose.yaml) — this avoids
conflicting with the SQLAlchemy that Airflow itself uses internally.
"""

import os
from datetime import datetime, timedelta
from typing import Any

from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule

from airflow import DAG

# Values come from configs/secrets.env (SEEDER_ROOT/UV_PROJECT), injected via the
# &airflow_env anchor in airflow/docker-compose.yaml — CLAUDE.md's "Zero Hardcode" rule.
SEEDER_ROOT = os.environ["SEEDER_ROOT"]
UV_PROJECT = os.environ["UV_PROJECT"]

DEFAULT_ARGS: dict[str, Any] = {
    "owners": "data-engineering",
    "depends_on_past": False,
    "start_date": datetime(2025, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def should_mutate(**context: Any) -> bool:
    """Gate for the hourly mutation stage: the first */10 tick of each hour, plus every manual run
    (so a hand-triggered run exercises the whole chain)."""
    if context["dag_run"].run_type == "manual":
        return True
    return context["logical_date"].minute < 10


def seeder_task(task_id: str, relative_path: str, extra_args: str = "") -> BashOperator:
    """BashOperator that runs a dbapi seeder via uv, in an Airflow-isolated venv.

    PYTHONPATH here is intentionally ONLY `/dockervol:/dockervol/dbapi` (without
    `/dockervol/configs` from the worker's global environment) —
    `configs/api/` and `dbapi/api/` collide on the `api` package name
    when both are on the path at the same time (the first has `__init__.py`,
    the second doesn't, and Python always resolves the package with
    `__init__.py`, breaking `import api.schemas.*`). `configs.*` still
    resolves normally from `/dockervol` (which is the parent of both `dbapi/`
    and `configs/`, the same sibling structure as the local repo).
    """
    command = (
        f"PYTHONPATH=/dockervol:/dockervol/dbapi "
        f"uv run --project {UV_PROJECT} python {SEEDER_ROOT}/{relative_path} {extra_args}"
    ).strip()
    return BashOperator(task_id=task_id, bash_command=command)


def contract_drift_task() -> BashOperator:
    """Blocks the run when the api data contracts (YAML), the Pydantic schemas, the SQLAlchemy
    models and the real Postgres tables drift apart (tests/contracts: file-vs-file checks plus
    model/contract-vs-Postgres: columns, types, nullability, PKs, FKs). About a second. REQUIRE_DB_DRIFT=1 makes an
    unreachable database fail the task instead of skipping the live checks. retries=0: a drift
    doesn't fix itself in 5 minutes, so fail fast and loud. Same PYTHONPATH rule as seeder_task.
    """
    command = (
        f"cd {UV_PROJECT} && REQUIRE_DB_DRIFT=1 PYTHONPATH=/dockervol:/dockervol/dbapi "
        f"uv run --project {UV_PROJECT} --group dev pytest tests/contracts -p no:cacheprovider"
    )
    return BashOperator(task_id="contract_drift_check", bash_command=command, retries=0)


with DAG(
    dag_id="nexomart_seeder_dag",
    default_args=DEFAULT_ARGS,
    description=(
        "Populates Postgres via the standardized dbapi seeders, respecting "
        "dimensional integrity (FKs always read from the database, never made up)"
    ),
    # every 15 min — steady-state timing established 2026-09-02: 9 uncontended runs averaged
    # 873s (14.5min), min 370s, max 1459s (see docs/02-engenharia-software/06_SEEDER_MICROBATCHING.md and the DAG-run
    # analysis that day). max_active_runs=1 below means a run overrunning 15min just delays the
    # next tick rather than overlapping. Matches the 10-15min target this file's docstring and
    # CLAUDE.md's ranges table were already calibrated for. Was 40min before this, daily before that.
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    # max_active_tasks reduced from the unset default (16) 2026-08-21: docs/02-engenharia-software/06_SEEDER_MICROBATCHING.md's
    # Problem 6 found several heavy bulk_copy() tasks (purchase_detail, purchase_audit,
    # person_customer) fighting for the same disk when scheduled concurrently, inflating
    # person_customer from an isolated 5m28s to 12m49s in the one full clean run measured so far.
    # 8 is a starting point (half the implicit default) — the ~28 lightweight tasks don't need much
    # concurrency to stay fast, so this mainly caps how many heavy tasks can overlap at once.
    # Re-tune once a few more real runs establish steady-state timing (see that doc's "what's
    # still open"). See the `person_customer >> purchase_audit >> purchase_detail` resource-
    # serialization edge below in the `derived` TaskGroup for the specific fix targeting these
    # three tasks — that edge, not this global cap, is what's being re-tested 2026-09-05.
    max_active_tasks=8,
    # dagrun_timeout removed 2026-08-21: a 15min (then 45min) cap kept killing runs mid-flight
    # before the real bottleneck (I/O contention under concurrent heavy COPY tasks — see
    # docs/02-engenharia-software/06_SEEDER_MICROBATCHING.md) could even be measured. Worse, the SIGTERM only kills the
    # Airflow-side client process, not the in-flight Postgres backend query, so a timed-out run
    # left orphaned COPY/SELECT statements still burning I/O on the server for minutes after
    # Airflow had already marked the task "skipped" — actively making the contention worse.
    # Letting runs finish naturally until real steady-state timing is known; reintroduce a
    # timeout once that number is established, sized to it rather than to the 10-15min target.
    tags=["seeder", "nexomart", "chaos-engineering"],
) as dag:
    start_seeder: DummyOperator = DummyOperator(task_id="start")
    contract_drift_check: BashOperator = contract_drift_task()

    # ==================== MASTER DATA (category 3 — fixed lists, chaos-only) ====================
    with TaskGroup(group_id="master_data") as master_data:
        hr_department: BashOperator = seeder_task(
            "hr_department", "humanresources/humanresources_department.py"
        )
        hr_job_role: BashOperator = seeder_task(
            "hr_job_role", "humanresources/humanresources_job_role.py"
        )
        product_category: BashOperator = seeder_task(
            "product_category", "product/product_category.py"
        )
        product_model: BashOperator = seeder_task("product_model", "product/product_model.py")
        person_country: BashOperator = seeder_task("person_country", "person/person_country.py")
        person_state_province: BashOperator = seeder_task(
            "person_state_province", "person/person_state_province.py"
        )
        marketing_channel: BashOperator = seeder_task(
            "marketing_channel", "marketing/marketing_channel.py"
        )
        sales_special_offer: BashOperator = seeder_task(
            "sales_special_offer", "sales/sales_special_offer.py"
        )
        warehouse_transaction_type: BashOperator = seeder_task(
            "warehouse_transaction_type", "warehouse/transaction_type.py"
        )
        sales_channel: BashOperator = seeder_task("sales_channel", "sales/sales_channel.py")

        person_country >> person_state_province

    # ==================== DIMENSIONS (category 1 root — random volume, no flags) ====================
    with TaskGroup(group_id="dimensions") as dimensions:
        product: BashOperator = seeder_task("product", "product/product.py")
        person_customer: BashOperator = seeder_task("person_customer", "person/person_customer.py")
        purchase_vendor: BashOperator = seeder_task(
            "purchase_vendor", "purchasing/purchase_purchaseorder_vendor.py"
        )
        hr_employee: BashOperator = seeder_task(
            "hr_employee", "humanresources/humanresources_employee.py"
        )
        warehouse_location: BashOperator = seeder_task(
            "warehouse_location", "warehouse/warehouse_location.py"
        )
        sales_seller: BashOperator = seeder_task("sales_seller", "sales/sales_seller.py")

    # ==================== FACTS (category 1 fact — random volume, no flags) ====================
    with TaskGroup(group_id="facts") as facts:
        sales_order: BashOperator = seeder_task("sales_order", "sales/sales_order.py")
        sales_return_order: BashOperator = seeder_task(
            "sales_return_order", "sales/sales_return_order.py"
        )
        purchase_header: BashOperator = seeder_task(
            "purchase_header", "purchasing/purchase_purchaseorderheader.py"
        )
        product_inventory: BashOperator = seeder_task(
            "product_inventory", "warehouse/product_inventory.py"
        )
        transaction_history: BashOperator = seeder_task(
            "transaction_history", "warehouse/transaction_history.py"
        )

        sales_order >> sales_return_order

    # ==================== DERIVED (category 2 — fan-out from existing data, chaos-only) ====================
    with TaskGroup(group_id="derived") as derived:
        purchase_detail: BashOperator = seeder_task(
            "purchase_detail", "purchasing/purchase_purchaseorderdetail.py"
        )
        purchase_audit: BashOperator = seeder_task(
            "purchase_audit", "purchasing/purchase_purchaseorderaudit.py"
        )
        marketing_campaign: BashOperator = seeder_task(
            "marketing_campaign", "marketing/marketing_campaign.py"
        )
        marketing_adgroup: BashOperator = seeder_task(
            "marketing_adgroup", "marketing/marketing_adgroup.py"
        )
        marketing_ads: BashOperator = seeder_task("marketing_ads", "marketing/marketing_ads.py")
        marketing_daily_performance: BashOperator = seeder_task(
            "marketing_daily_performance", "marketing/marketing_daily_performance.py"
        )
        sales_special_offer_product: BashOperator = seeder_task(
            "sales_special_offer_product", "sales/sales_special_offer_product.py"
        )
        product_embedding: BashOperator = seeder_task(
            "product_embedding", "product/product_embedding.py"
        )
        person_customer_email: BashOperator = seeder_task(
            "person_customer_email", "person/person_customer_email.py"
        )

        marketing_campaign >> marketing_adgroup >> marketing_ads >> marketing_daily_performance

    # ==================== MUTATION (hourly, after the seeders, before ingestion) ====================
    # ignore_downstream_trigger_rules=False: on a skipped tick only the mutation tasks are skipped,
    # not mutation_done / trigger_ingestion (the default True would skip the whole rest of the DAG).
    mutator_gate: ShortCircuitOperator = ShortCircuitOperator(
        task_id="mutator_gate",
        python_callable=should_mutate,
        ignore_downstream_trigger_rules=False,
    )
    with TaskGroup(group_id="mutation") as mutation:
        # sales.* and audit-type tables only ever get a soft delete (is_active=false) — that rule
        # lives in each script's HARD_DELETE_ALLOWED, not here. No cross-table ordering: each
        # script only samples and mutates rows already in its own table.
        for mutation_task_id, mutation_script in [
            ("sales_order", "sales/sales_order_mutate.py"),
            ("sales_return_order", "sales/sales_return_order_mutate.py"),
            ("sales_seller", "sales/sales_seller_mutate.py"),
            ("sales_eventlog", "sales/sales_eventlog_mutate.py"),
            ("purchase_audit", "purchasing/purchase_purchaseorderaudit_mutate.py"),
            ("purchase_header", "purchasing/purchase_purchaseorderheader_mutate.py"),
            ("purchase_detail", "purchasing/purchase_purchaseorderdetail_mutate.py"),
            ("purchase_vendor", "purchasing/purchase_purchaseorder_vendor_mutate.py"),
            ("person_customer", "person/person_customer_mutate.py"),
            ("person_customer_email", "person/person_customer_email_mutate.py"),
            ("transaction_history", "warehouse/transaction_history_mutate.py"),
            ("product_inventory", "warehouse/product_inventory_mutate.py"),
            ("product", "product/product_mutate.py"),
            ("marketing_campaign", "marketing/marketing_campaign_mutate.py"),
            ("marketing_daily_performance", "marketing/marketing_daily_performance_mutate.py"),
            ("hr_employee", "humanresources/humanresources_employee_mutate.py"),
        ]:
            seeder_task(mutation_task_id, mutation_script)
    # Join that always succeeds once the mutation tasks are done, skipped or failed, so a mutator
    # problem (or a skipped tick) never blocks the ingestion trigger below.
    mutation_done: DummyOperator = DummyOperator(
        task_id="mutation_done", trigger_rule=TriggerRule.ALL_DONE
    )

    # ==================== TRIGGER INGESTION (separate DAG: nexomart_ingestion_dag) ====================
    # Fires only after ALL seeding for this DAG run is done (edge added below:
    # [master_data, dimensions, facts, derived] >> trigger_ingestion — all 4 groups listed
    # explicitly because some tasks, e.g. sales_return_order/product_inventory/sales_channel, are
    # leaves of their group with no downstream seeder at all, so a plain
    # `derived >> trigger_ingestion` wouldn't actually wait for them), so nexomart_ingestion_dag
    # reads a stable snapshot instead of racing the seeders. `wait_for_completion=True` so this
    # DAG run's own success/failure genuinely reflects whether ingestion landed cleanly, and so
    # `max_active_runs=1` on this DAG blocks the next seeder tick from starting until ingestion
    # for this one has actually finished — see this file's docstring for why that matters.
    trigger_ingestion: Any = TriggerDagRunOperator(
        task_id="trigger_ingestion",
        trigger_dag_id="nexomart_ingestion_dag",
        wait_for_completion=True,
        poke_interval=30,
    )

    end_seeder: DummyOperator = DummyOperator(task_id="end")

    # ==================== FINE-GRAINED DEPENDENCIES BETWEEN GROUPS ====================
    # Each edge below mirrors a real select() that the destination seeder performs before
    # generating data — dimensional integrity, not just schema order.

    # -> dimensions
    [product_category, product_model] >> product
    person_state_province >> person_customer
    [hr_department, hr_job_role, person_state_province] >> hr_employee
    person_country >> sales_seller

    # -> facts
    [person_customer, sales_channel, sales_special_offer, sales_seller, product] >> sales_order
    [purchase_vendor, hr_employee] >> purchase_header
    [product, warehouse_location] >> product_inventory
    [product, warehouse_location, warehouse_transaction_type, sales_order] >> transaction_history

    # -> derived
    [purchase_header, hr_employee] >> purchase_audit
    purchase_header >> purchase_detail
    marketing_channel >> marketing_campaign
    [sales_special_offer, product] >> sales_special_offer_product
    product >> product_embedding
    person_customer >> person_customer_email

    # -> trigger_ingestion (seeder -> ingestion: only once every seeder in this run has finished)
    start_seeder >> contract_drift_check >> [master_data, dimensions, facts, derived]
    # seeders -> (hourly) mutation -> ingestion. The direct seeders >> trigger_ingestion edge keeps
    # a seeder failure blocking ingestion even though mutation_done runs on all_done.
    [master_data, dimensions, facts, derived] >> mutator_gate >> mutation >> mutation_done
    [master_data, dimensions, facts, derived] >> trigger_ingestion
    mutation_done >> trigger_ingestion >> end_seeder

    # ==================== RESOURCE SERIALIZATION — REMOVED 2026-09-05, was NOT an FK dependency ====================
    # person_customer, purchase_audit, and purchase_detail are the three heaviest bulk_copy()
    # tasks (docs/02-engenharia-software/06_SEEDER_MICROBATCHING.md, Problem 6) — nothing in their actual seeder code
    # reads from or depends on either of the other two (verified: neither purchasing seeder
    # references customer data at all). An artificial edge here
    # (`person_customer >> purchase_audit >> purchase_detail`) used to force them to run one at a
    # time to avoid I/O contention (person_customer: 5m28s isolated vs 12m49s concurrent,
    # measured 2026-08-21). Re-tested 2026-09-05 after two changes made since that measurement —
    # Postgres data moved to a dedicated SSD-backed disk, and effective_io_concurrency/
    # random_page_cost were tuned — by removing the edge and watching a live run
    # (scheduled__2026-09-05T11:40:00+00:00): person_customer (55s), purchase_audit (40s) and
    # purchase_detail (14s) all genuinely overlapped in wall-clock time with no inflation. Edge
    # left removed based on this. See docs/02-engenharia-software/06_SEEDER_MICROBATCHING.md for the full write-up — watch
    # the next several scheduled runs for any resurgence before fully trusting this on one
    # measurement, and restore the edge if any of these three inflate again.
