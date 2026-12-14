# ruff: noqa: E402
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dbapi"))

pytest.importorskip("sqlalchemy")

from api.samples.purchase_audit import APPROVER_ACTIONS, trail_for_status
from api.schemas.purchasing.purchasing_orderaudit import AuditAction
from api.seeder.purchasing.purchase_purchaseorderaudit import get_purchase_order_audit

NOW = datetime(2026, 12, 13, 12, 0, 0)
REQUESTERS = [1, 2, 3]
MANAGERS = [90, 91]


def actions(status):
    return [a.value for a in trail_for_status(status)]


def test_trail_follows_the_status():
    assert actions("pending") == ["created"]
    assert actions("waiting_approval") == ["created", "submitted"]
    assert actions("approved") == ["created", "submitted", "approved"]
    assert actions("rejected") == ["created", "submitted", "rejected"]
    assert actions("completed") == ["created", "submitted", "approved", "closed"]
    assert actions("canceled") == ["created", "canceled"]


def test_capitalised_and_unknown_statuses():
    assert actions("Approved") == actions("approved")
    assert actions("Cancelled") == actions("canceled")
    assert actions("Shipped") == actions("approved")
    assert actions(" COMPLETED ") == actions("completed")
    assert actions(None) == ["created"]
    assert actions("something_else") == ["created"]


def build(headers):
    return get_purchase_order_audit(headers, REQUESTERS, MANAGERS, apply_chaos=False, now=NOW)


def test_each_header_gets_exactly_its_own_trail():
    headers = [
        ("PO-1", "pending"),
        ("PO-2", "completed"),
        ("PO-3", "canceled"),
        ("PO-4", "rejected"),
    ]
    rows = build(headers)

    by_header = {}
    for row in rows:
        by_header.setdefault(row["purchaseorderheader_id"], []).append(row)

    assert {h: len(r) for h, r in by_header.items()} == {"PO-1": 1, "PO-2": 4, "PO-3": 2, "PO-4": 3}
    for header_id, status in headers:
        ordered = sorted(by_header[header_id], key=lambda r: r["created_at"])
        assert [r["action"] for r in ordered] == actions(status)


def test_no_decision_on_a_pending_order_and_no_duplicates():
    rows = build([("PO-1", "pending"), ("PO-2", "waiting_approval")])
    assert {r["action"] for r in rows} <= {"created", "submitted"}
    keys = [(r["purchaseorderheader_id"], r["action"]) for r in rows]
    assert len(keys) == len(set(keys))


def test_actors_and_timestamps():
    rows = build([(f"PO-{i}", "completed") for i in range(50)])
    approver_values = {a.value for a in APPROVER_ACTIONS}

    for row in rows:
        if row["action"] in approver_values:
            assert row["employee_id"] in MANAGERS
        else:
            assert row["employee_id"] in REQUESTERS
        # run time, never in the future, never backdated
        assert row["created_at"] <= NOW
        assert (NOW - row["created_at"]).total_seconds() < 1

    for i in range(50):
        trail = sorted(
            (r for r in rows if r["purchaseorderheader_id"] == f"PO-{i}"),
            key=lambda r: r["created_at"],
        )
        stamps = [r["created_at"] for r in trail]
        assert stamps == sorted(set(stamps))  # strictly increasing inside a trail
        assert stamps[-1] == NOW  # the last action is the run time: it is the next watermark


def test_every_action_is_a_known_enum_value():
    known = {a.value for a in AuditAction}
    rows = build([("PO-1", "completed"), ("PO-2", "canceled"), ("PO-3", "Shipped")])
    assert {r["action"] for r in rows} <= known


def test_no_headers_or_no_employees_gives_nothing():
    assert get_purchase_order_audit([], REQUESTERS, MANAGERS, apply_chaos=False) == []
    assert get_purchase_order_audit([("PO-1", "pending")], [], None, apply_chaos=False) == []


def test_transition_actions_add_only_the_missing_stages():
    from api.samples.purchase_audit import transition_actions

    def t(old, new):
        return [a.value for a in transition_actions(old, new)]

    assert t("pending", "Approved") == ["submitted", "approved"]
    assert t("waiting_approval", "Cancelled") == ["canceled"]
    assert t("approved", "Completed") == ["closed"]
    assert t("rejected", "Approved") == ["approved"]
    assert t("completed", "Approved") == ["modified"]  # a reversal adds no stage
    assert t("approved", "Shipped") == ["modified"]
    assert t("canceled", "Cancelled") == []  # spelling only
    assert t("approved", "approved") == []
    assert t(None, "Completed") == ["submitted", "approved", "closed"]


def test_transition_rows_are_ordered_and_use_the_right_actor():
    from api.samples.purchase_audit import transition_rows

    rows = transition_rows("PO-9", 7, 90, "pending", "Completed", NOW)

    assert [r["action"].value for r in rows] == ["submitted", "approved", "closed"]
    assert [r["employee_id"] for r in rows] == [7, 90, 90]  # requester submits, manager decides
    stamps = [r["created_at"] for r in rows]
    assert stamps == sorted(set(stamps)) and stamps[-1] == NOW
    assert all("(status pending -> Completed)" in r["obs"] for r in rows)
    assert transition_rows("PO-9", 7, 90, "canceled", "Cancelled", NOW) == []


def test_forward_transitions_only_move_forward():
    from api.samples.purchase_audit import (
        FORWARD_STATUS_TRANSITIONS,
        TRAIL_BY_STATUS,
        transition_actions,
    )

    terminal = {"rejected", "canceled", "cancelled", "completed"}
    assert terminal.isdisjoint(FORWARD_STATUS_TRANSITIONS)  # closed orders are never touched

    for old, (targets, weights) in FORWARD_STATUS_TRANSITIONS.items():
        assert len(targets) == len(weights) and all(w > 0 for w in weights)
        for new in targets:
            assert new in TRAIL_BY_STATUS and new != old
            actions = transition_actions(old, new)
            # a real step forward: it adds stages and is never a reversal ("modified")
            assert actions and "modified" not in {a.value for a in actions}
