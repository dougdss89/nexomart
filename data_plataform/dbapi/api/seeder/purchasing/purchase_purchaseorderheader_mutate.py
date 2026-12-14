import asyncio
import random
from datetime import UTC, datetime, timedelta

from api.database import AsyncSessionLocal
from api.models.humanresources.employee import HumanResourcesEmployeeModel
from api.models.humanresources.jobrole import HumanResourcesJobRoleModel
from api.models.purchasing.purchaseorderaudit import PurchaseOrderAuditModel
from api.models.purchasing.purchaseorderheader import PurchaseOrderHeaderModel
from api.models.purchasing.vendor import PurchaseVendorModel  # noqa: F401
from api.samples.purchase_audit import (
    FORWARD_STATUS_TRANSITIONS,
    canonical_status,
    transition_rows,
)
from api.schemas.purchasing.purchasing_orderaudit import PurchaseOrderAudit
from api.utils.cli_common import build_parser, bulk_copy
from api.utils.mutator_common import (
    add_mutation_args,
    resolve_mutation_args,
    run_mutation,
    snapshot_columns,
)
from sqlalchemy import or_, select

# PurchaseVendorModel: unused directly, but purchaseorderheader has an FK to it — see
# humanresources_employee_mutate.py's comment for the full explanation (same root cause).

SCHEMA_NAME = "purchasing"
TABLE_NAME = "purchasing.purchaseorderheader"
HARD_DELETE_ALLOWED = False  # purchaseorderdetail AND purchaseorderaudit both fan out from
# this table (CLAUDE.md's fan-out seeder list) with no DB-level FK anymore — partitioning
# purchaseorderheader (composite PK) dropped that constraint, so a hard delete here leaves
# both children orphaned with no error at all, and later frees the purchaseorderheader_id for
# reuse by a new row, which then collides with the orphaned children's PKs
# ("<header_id>-01" etc). Confirmed live 2026-09-04: 1,508 orphaned purchaseorderdetail rows
# and 9,667 orphaned purchaseorderaudit rows already accumulated in well under an hour of the
# mutator DAG's hourly schedule, and one specific ID-reuse collision
# (PO-368334211) that broke nexomart_seeder_dag's derived.purchase_detail task. Soft-delete
# (is_active=false) matches the treatment purchaseorderaudit — the sibling this comment used
# to say wasn't like — already gets, for exactly this reason.

MANAGEMENT_KEYWORDS = ["gerente", "manager", "diretor", "director", "chief"]
PK_COLUMNS = [c.name for c in PurchaseOrderHeaderModel.__table__.primary_key.columns]


async def only_in_flight_orders(session, rows: list[dict]) -> list[dict]:
    """Drops the sampled orders that are already terminal; tags the rest with `_old_status`."""
    current = await snapshot_columns(session, PurchaseOrderHeaderModel, rows, ["status"])
    kept = []
    for row in rows:
        status = canonical_status(current.get(tuple(row[c] for c in PK_COLUMNS), {}).get("status"))
        if status in FORWARD_STATUS_TRANSITIONS:
            kept.append({**row, "_old_status": status})
    return kept


def apply_updates(rows: list[dict]) -> list[dict]:
    """Orders only move forward until they close (see FORWARD_STATUS_TRANSITIONS); completed ones
    also get their ship and finish dates."""
    for row in rows:
        targets, weights = FORWARD_STATUS_TRANSITIONS[row.pop("_old_status")]
        status = random.choices(targets, weights=weights)[0]
        row["status"] = status
        if status == "completed":
            row["ship_date"] = datetime.now(UTC) - timedelta(days=random.randint(0, 10))
            row["orderfinished_date"] = datetime.now(UTC)
    return rows


async def log_status_changes(session, changes: list[dict]) -> None:
    """The audit actions each status change adds to purchaseorderaudit (only the stages the order
    did not have yet), so the trail keeps the history instead of only the header being overwritten.
    The requester is the header's own employee, the approver a manager."""
    changes = [c for c in changes if "status" in c["new"]]
    if not changes:
        return

    requesters = await snapshot_columns(
        session, PurchaseOrderHeaderModel, [c["pk"] for c in changes], ["employee_id"]
    )
    manager_ids = list(
        (
            await session.execute(
                select(HumanResourcesEmployeeModel.employee_id)
                .join(
                    HumanResourcesJobRoleModel,
                    HumanResourcesEmployeeModel.jobrole_id == HumanResourcesJobRoleModel.jobrole_id,
                )
                .where(
                    or_(
                        *[
                            HumanResourcesJobRoleModel.job_title.ilike(f"%{kw}%")
                            for kw in MANAGEMENT_KEYWORDS
                        ]
                    )
                )
            )
        )
        .scalars()
        .all()
    )
    if not manager_ids:
        print(f"⚠️ {TABLE_NAME}: no manager found, status changes not logged")
        return

    now = datetime.now()
    audits = []
    for change in changes:
        pk = change["pk"]
        requester = requesters.get(tuple(pk[c] for c in PK_COLUMNS), {}).get("employee_id")
        approver = random.choice(manager_ids)
        for payload in transition_rows(
            pk["purchaseorderheader_id"],
            requester or approver,
            approver,
            change["old"].get("status"),
            change["new"].get("status"),
            now,
        ):
            audit = PurchaseOrderAudit(audit_id=1, **payload).model_dump()
            audit.pop("audit_id")  # placeholder for the schema's gt=0; the database assigns it
            audits.append(audit)

    written = await bulk_copy(session, PurchaseOrderAuditModel, audits)
    print(
        f"📜 {TABLE_NAME}: {written:,} status-change actions logged to purchasing.purchaseorderaudit"
    )


async def mutate(count: int, delete_ratio: float, batch_size: int):
    async with AsyncSessionLocal() as session:
        await run_mutation(
            session,
            PurchaseOrderHeaderModel,
            label=TABLE_NAME,
            count=count,
            delete_ratio=delete_ratio,
            batch_size=batch_size,
            apply_updates=apply_updates,
            hard_delete_allowed=HARD_DELETE_ALLOWED,
            prepare_updates=only_in_flight_orders,
            on_update=log_status_changes,
        )


if __name__ == "__main__":
    parser = build_parser(f"CDC mutation seeder (UPDATE/DELETE) for {TABLE_NAME}")
    add_mutation_args(parser, schema=SCHEMA_NAME, table=TABLE_NAME)
    args = parser.parse_args()
    count, delete_ratio, batch_size = resolve_mutation_args(
        args, schema=SCHEMA_NAME, table=TABLE_NAME
    )
    asyncio.run(mutate(count, delete_ratio, batch_size))
