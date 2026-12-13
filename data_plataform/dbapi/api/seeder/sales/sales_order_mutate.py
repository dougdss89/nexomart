import asyncio
import random

from api.database import AsyncSessionLocal
from api.models.person.seller import SellerModel  # noqa: F401
from api.models.sales.ordereventlog import SalesOrderEventLogModel
from api.models.sales.saleschannel import SalesChannelModel  # noqa: F401
from api.models.sales.salesorder import SalesOrderModel
from api.models.sales.specialoffer import SpecialOfferModel  # noqa: F401
from api.seeder.sales.sales_eventlog import transition_events
from api.services.sales.sales_event_log_service import SalesEventLogService
from api.utils.cli_common import build_parser, bulk_copy
from api.utils.mutator_common import (
    add_mutation_args,
    resolve_mutation_args,
    run_mutation,
    snapshot_columns,
)

# SellerModel/SalesChannelModel/SpecialOfferModel: unused directly, but salesorder has FKs to
# all three — see humanresources_employee_mutate.py's comment for the full explanation (same
# root cause).

SCHEMA_NAME = "sales"
TABLE_NAME = "sales.salesorder"
HARD_DELETE_ALLOWED = False  # sales schema — DELETE always resolves to a soft flag

# Orders only move forward until they close: an order still in flight (open / partial_*) is pushed
# toward finalized (or canceled), so every order ends up closed however long it has existed.
# finalized and canceled are terminal and are never touched. {current status: (targets, weights)}
FORWARD_TRANSITIONS = {
    "open": (["partial_shipped", "partial_payment", "finalized", "canceled"], [25, 10, 55, 10]),
    "partial_shipped": (["finalized", "canceled"], [95, 5]),
    "partial_payment": (["finalized", "canceled"], [80, 20]),
}

PK_COLUMNS = [c.name for c in SalesOrderModel.__table__.primary_key.columns]


async def only_in_flight_orders(session, rows: list[dict]) -> list[dict]:
    """Drops the sampled orders that are already terminal; tags the rest with `_old_status`."""
    current = await snapshot_columns(session, SalesOrderModel, rows, ["order_status"])
    kept = []
    for row in rows:
        status = current.get(tuple(row[c] for c in PK_COLUMNS), {}).get("order_status")
        if status in FORWARD_TRANSITIONS:
            kept.append({**row, "_old_status": status})
    return kept


def apply_updates(rows: list[dict]) -> list[dict]:
    for row in rows:
        targets, weights = FORWARD_TRANSITIONS[row.pop("_old_status")]
        row["order_status"] = random.choices(targets, weights=weights)[0]
    return rows


async def log_status_changes(session, changes: list[dict]) -> None:
    """The events each status change adds to ordereventlog (only the stages not logged yet),
    so the log keeps the history instead of the order row being overwritten."""
    events = [
        event
        for change in changes
        for event in transition_events(
            change["pk"]["salesorder_id"],
            change["pk"]["order_date"],
            change["old"].get("order_status"),
            change["new"].get("order_status"),
        )
    ]
    written = await bulk_copy(
        session, SalesOrderEventLogModel, SalesEventLogService.to_rows(events)
    )
    print(f"📜 {TABLE_NAME}: {written:,} status-change events logged to sales.ordereventlog")


async def mutate(count: int, delete_ratio: float, batch_size: int):
    async with AsyncSessionLocal() as session:
        await run_mutation(
            session,
            SalesOrderModel,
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
    parser = build_parser(f"CDC mutation seeder (UPDATE/soft-DELETE) for {TABLE_NAME}")
    add_mutation_args(parser, schema=SCHEMA_NAME, table=TABLE_NAME)
    args = parser.parse_args()
    count, delete_ratio, batch_size = resolve_mutation_args(
        args, schema=SCHEMA_NAME, table=TABLE_NAME
    )
    asyncio.run(mutate(count, delete_ratio, batch_size))
