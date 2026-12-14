"""Audit trail of a purchase order: which actions each header status went through.

Kept apart from the seeder (which imports the database and MinIO settings) so the backfill script
can use the same table.
"""

import uuid
from datetime import datetime, timedelta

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
    AuditAction.MODIFIED: "Pedido alterado",
}


def trail_for_status(status: str | None) -> tuple[AuditAction, ...]:
    """Actions an order in `status` has gone through, in order."""
    return TRAIL_BY_STATUS.get((status or "").strip().lower(), (AuditAction.CREATED,))


def canonical_status(status: str | None) -> str:
    """Lowercase status with the British spelling folded in, to tell a real change from a case change."""
    value = (status or "").strip().lower()
    return "canceled" if value == "cancelled" else value


def transition_actions(old_status: str | None, new_status: str | None) -> tuple[AuditAction, ...]:
    """Actions an order gains when its status changes after creation, in order.

    Only the stages the old trail does not have: pending -> approved adds submitted and approved,
    approved -> completed adds closed, anything -> canceled adds canceled. A change that adds no
    stage (a reversal such as completed -> approved, or approved -> shipped) is logged as
    `modified`. () when the status did not really change ("canceled" -> "Cancelled").
    """
    if canonical_status(old_status) == canonical_status(new_status):
        return ()
    old = trail_for_status(old_status)
    added = tuple(a for a in trail_for_status(new_status) if a not in old)
    return added or (AuditAction.MODIFIED,)


def transition_rows(
    header_id: str,
    requester_id: int,
    approver_id: int,
    old_status: str | None,
    new_status: str | None,
    now: datetime,
) -> list[dict]:
    """Audit payloads for one status change (without audit_id, which the database assigns).

    created_at is `now`, the actions 1 ms apart and the last at `now`, like the seeder and the
    backfill: the table is partitioned by created_at and the seeder's watermark is its newest value.
    """
    actions = transition_actions(old_status, new_status)
    rows = []
    for position, action in enumerate(actions):
        created_at = now - timedelta(milliseconds=len(actions) - 1 - position)
        rows.append(
            {
                "purchaseorderheader_id": header_id,
                "action": action,
                "employee_id": approver_id if action in APPROVER_ACTIONS else requester_id,
                "obs": f"{OBS_BY_ACTION[action]} (status {old_status} -> {new_status})"[:200],
                "created_at": created_at,
                "updated_at": created_at,
                "is_active": True,
                "row_guid": uuid.uuid4(),
            }
        )
    return rows


# Statuses a purchase order can move to once it exists, by current status (canonical spelling), with
# weights. Orders only move forward until they close: pending -> waiting_approval -> approved ->
# completed, with rejected and canceled as the other exits. rejected, canceled and completed are
# terminal and never touched; "shipped" is an approved order on its way.
# {current status: (targets, weights)}
FORWARD_STATUS_TRANSITIONS: dict[str, tuple[list[str], list[int]]] = {
    "pending": (["waiting_approval", "approved", "canceled"], [60, 30, 10]),
    "waiting_approval": (["approved", "rejected", "canceled"], [65, 25, 10]),
    "approved": (["completed", "canceled"], [90, 10]),
    "shipped": (["completed", "canceled"], [90, 10]),
}
