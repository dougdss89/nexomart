"""Audit trail of a purchase order: which actions each header status went through.

Kept apart from the seeder (which imports the database and MinIO settings) so the backfill script
can use the same table.
"""

from api.schemas.purchasing.purchasing_orderaudit import AuditAction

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
