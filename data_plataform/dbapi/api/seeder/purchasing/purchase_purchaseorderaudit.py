import asyncio
import os
import random
import sys
import uuid
from datetime import datetime, timedelta

from api.config.seeder_config import get_ranges
from api.database import AsyncSessionLocal
from api.models.humanresources.employee import HumanResourcesEmployeeModel
from api.models.humanresources.jobrole import HumanResourcesJobRoleModel
from api.models.purchasing.purchaseorderaudit import PurchaseOrderAuditModel
from api.models.purchasing.purchaseorderheader import PurchaseOrderHeaderModel
from api.schemas.purchasing.purchasing_orderaudit import AuditAction, PurchaseOrderAudit
from api.seeder.chaos import apply_purchase_audit_chaos
from api.utils.cli_common import add_chaos_args, build_parser, bulk_copy, resolve_chaos_args
from api.utils.quarantine import get_quarantine
from sqlalchemy import func, or_, select

# Adjust path to import API modules
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../")))

MANAGEMENT_KEYWORDS = ["gerente", "manager", "diretor", "director", "chief"]

# Actions a header went through to reach each status, in order. Keys are lowercase: the header
# mutator and the chaos also write capitalised variants ("Approved", "Cancelled") and "Shipped",
# which is an approved order on its way. A status not listed gets only `created`.
TRAIL_BY_STATUS: dict[str, tuple[AuditAction, ...]] = {
    "pending": (AuditAction.CREATED,),
    "waiting_approval": (AuditAction.CREATED, AuditAction.SUBMITTED),
    "approved": (AuditAction.CREATED, AuditAction.SUBMITTED, AuditAction.APPROVED),
    "shipped": (AuditAction.CREATED, AuditAction.SUBMITTED, AuditAction.APPROVED),
    "rejected": (AuditAction.CREATED, AuditAction.SUBMITTED, AuditAction.REJECTED),
    "completed": (
        AuditAction.CREATED,
        AuditAction.SUBMITTED,
        AuditAction.APPROVED,
        AuditAction.CLOSED,
    ),
    "canceled": (AuditAction.CREATED, AuditAction.CANCELED),
    "cancelled": (AuditAction.CREATED, AuditAction.CANCELED),
}

# The requester raises, submits and cancels; a manager decides and closes.
APPROVER_ACTIONS = {AuditAction.APPROVED, AuditAction.REJECTED, AuditAction.CLOSED}

OBS_BY_ACTION = {
    AuditAction.CREATED: "Pedido criado",
    AuditAction.SUBMITTED: "Pedido enviado para aprovação",
    AuditAction.APPROVED: "Pedido aprovado",
    AuditAction.REJECTED: "Pedido rejeitado",
    AuditAction.CANCELED: "Pedido cancelado",
    AuditAction.CLOSED: "Pedido concluído",
}


def trail_for_status(status: str | None) -> tuple[AuditAction, ...]:
    """Actions an order in `status` has gone through, in order."""
    return TRAIL_BY_STATUS.get((status or "").strip().lower(), (AuditAction.CREATED,))


def get_purchase_order_audit(
    headers: list[tuple[str, str | None]],
    valid_employee_ids: list[int],
    manager_employee_ids: list[int] | None = None,
    chaos_rate: float = 0.05,
    apply_chaos: bool = True,
    now: datetime | None = None,
) -> list[dict]:
    """
    Builds the audit trail of each header from its own status (see TRAIL_BY_STATUS), so a
    canceled order ends in `canceled` and a pending one has no decision yet.

    `headers`: (purchaseorderheader_id, status) pairs. created_at is the run time, like every row
    of a table partitioned by created_at (never backdated: a historical value needs a matching
    partition, and the retention would drop it). The actions of one trail are 1 ms apart, in
    order, the last at `now`, so the next run's watermark (max created_at) is exactly this run.
    """
    batch = []
    q = get_quarantine("purchasing.purchaseorderaudit")

    if not headers or not valid_employee_ids:
        return batch

    approver_pool = manager_employee_ids or valid_employee_ids
    now = now or datetime.now()

    for header_id, status in headers:
        requester_id = random.choice(valid_employee_ids)
        approver_id = random.choice(approver_pool)
        trail = trail_for_status(status)

        for position, action in enumerate(trail):
            created_at = now - timedelta(milliseconds=len(trail) - 1 - position)
            payload = {
                # audit_id is a placeholder only, for Pydantic validation (gt=0) — popped
                # below before insert. It's autoincrement in the database; setting a real
                # value here would restart at 1 on every run and collide with the PK from
                # previous runs, breaking the INSERT for the whole batch.
                "audit_id": 1,
                "purchaseorderheader_id": header_id,
                "action": action,
                "employee_id": approver_id if action in APPROVER_ACTIONS else requester_id,
                "obs": OBS_BY_ACTION[action],
                "created_at": created_at,
                "updated_at": created_at,
                "is_active": True,
                "row_guid": uuid.uuid4(),
            }
            with q.row(payload):
                validated_audit = PurchaseOrderAudit(**payload).model_dump()
                validated_audit.pop("audit_id", None)
                batch.append(validated_audit)

    if apply_chaos:
        batch = apply_purchase_audit_chaos(
            batch, valid_employee_ids, manager_employee_ids, chaos_rate=chaos_rate
        )

    q.finish()
    return batch


async def seed_purchase_order_audit(chaos_rate: float = 0.05, apply_chaos: bool = True):
    """Runs the audit trail load consuming REAL orders and employees.

    Root-cause fix (2026-08-17, revised same day): first attempt used an anti-join
    (`LEFT JOIN ... WHERE purchaseorderaudit.purchaseorderheader_id IS NULL`) instead of
    loading both full ID columns into Python — correct, but still measured slow against ~1.4M
    accumulated headers: Postgres has no index that identifies *which* headers lack an audit
    trail, so a Nested Loop Anti Join still walks header rows roughly in physical/insertion
    order until it accumulates enough misses, i.e. it still scans through most of the
    *matched* rows first. purchaseorderheader_id can't be used as a high-water mark either
    (it's a random "PO-XXXXXXXXX" business ID, not sequential), so this uses `created_at`
    instead (indexed by AuditMixin on every table): "pending" = headers created after the
    last audit batch's created_at, a plain indexed range scan. Correct as long as a run either
    fully commits its audit batch or rolls back entirely on error (true here), and as long as
    audit-seeding always runs strictly after header-seeding within the same DAG execution
    (true per the DAG's facts→derived TaskGroup ordering).

    2026-12-13: that design only works if audit.created_at is the batch time. The seeder was
    drawing it from a random past date (2020 onwards), so max(created_at) stayed days behind the
    newest headers: every run re-audited the same oldest pending headers (66-108 copies of a
    trail per header measured) while newer ones never got one (~90% of a header sample had no
    audit row), and the rows piled up in the default partition. created_at is now the run time and
    the trail follows the header's status (see TRAIL_BY_STATUS).
    """
    fan_out_limit = get_ranges(
        schema="purchasing", table="purchasing.purchaseorderheader"
    ).max_count

    async with AsyncSessionLocal() as session:
        watermark = await session.scalar(select(func.max(PurchaseOrderAuditModel.created_at)))
        # Only headers that don't have an audit trail yet — reprocessing an already
        # audited header just duplicates events without violating any constraint (audit_id is now
        # autoincrement), but grows without bound on every DAG run for no reason.
        pending_stmt = (
            select(PurchaseOrderHeaderModel.purchaseorderheader_id, PurchaseOrderHeaderModel.status)
            .order_by(PurchaseOrderHeaderModel.created_at)
            .limit(fan_out_limit)
        )
        if watermark is not None:
            pending_stmt = pending_stmt.where(PurchaseOrderHeaderModel.created_at > watermark)
        headers = [(row[0], row[1]) for row in (await session.execute(pending_stmt)).all()]
        employee_ids = (
            (await session.execute(select(HumanResourcesEmployeeModel.employee_id))).scalars().all()
        )

        manager_rows = await session.execute(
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
        manager_ids = list(manager_rows.scalars().all())

        if not headers or not employee_ids:
            print("⚠️ No header pending audit (or employees empty)! Run the base seeders first.")
            return

        print(f"📣 Seeding audit trail for {len(headers)} orders | chaos={chaos_rate:.2%}")
        audits = get_purchase_order_audit(
            headers,
            list(employee_ids),
            manager_ids or None,
            chaos_rate=chaos_rate,
            apply_chaos=apply_chaos,
        )

        try:
            total = await bulk_copy(session, PurchaseOrderAuditModel, audits)
            print(f"✅ {total} audit records seeded successfully!")
        except Exception as e:
            await session.rollback()
            print(f"❌ Error seeding audit trail: {e}")
            raise RuntimeError(f"Purchase order audit seeding aborted: {e}") from e


if __name__ == "__main__":
    parser = build_parser("Seeder for purchasing.purchaseorderaudit (fan-out of real headers)")
    add_chaos_args(parser, default_chaos_rate=0.05)
    args = parser.parse_args()
    chaos_rate, apply_chaos = resolve_chaos_args(args, default_chaos_rate=0.05)

    asyncio.run(seed_purchase_order_audit(chaos_rate=chaos_rate, apply_chaos=apply_chaos))
