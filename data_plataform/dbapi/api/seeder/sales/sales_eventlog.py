import argparse
import asyncio
import os
import random
import sys
from datetime import datetime, timedelta

# Adjust path to import API modules
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../")))

from api.database import AsyncSessionLocal
from api.models.sales.salesorder import SalesOrderModel
from api.samples.sales_eventlog import (
    ORDER_CANCELED_TEMPLATE,
    PAYMENT_REFUSED_TEMPLATE,
    SALES_EVENT_LOG_TEMPLATES,
)
from api.schemas.sales.sales_eventlog import (
    GPSLocation,
    SalesEventContext,
    SalesOrderEventLogSchema,
)
from api.seeder.chaos import apply_eventlog_chaos
from api.services.sales.sales_event_log_service import SalesEventLogService
from api.utils.cli_common import add_chaos_args, resolve_chaos_args, sample_fk_ids

# Widened 2026-09-05 (was 1-15 days back) so event_date spans multiple years, matching
# the wider order_date range in sales_order.py.
EARLIEST_TRANSACTION_DATE = datetime(2020, 1, 1)


def trail_for_status(order_status: str) -> list[dict]:
    """Event templates an order in `order_status` went through, in order. [] = no events.

    The two terminal outcomes close the trail: a canceled order ends in order_canceled (after
    0-2 early stages), a refused payment is a trail of its single payment_refused event.
    """
    flow = SALES_EVENT_LOG_TEMPLATES
    if order_status == "finalized":
        return flow
    if order_status == "partial_shipped":
        return flow[:-1]  # everything up to in_transit, not delivered yet
    if order_status == "canceled":
        return flow[: random.randint(0, 2)] + [ORDER_CANCELED_TEMPLATE]
    if order_status == "partial_payment":
        return [PAYMENT_REFUSED_TEMPLATE]
    return []  # "open" (and anything unknown): the enum has no "order created" event


def make_event(
    order_id: int, template: dict, event_date: datetime, reason: str | None = None
) -> SalesOrderEventLogSchema:
    """One event row for `order_id`; `reason` overrides the template's text."""
    return SalesOrderEventLogSchema(
        event_id=None,  # Auto-increment
        order_id=order_id,
        event_type=template["event_type"],
        event_date=event_date,
        event_data=SalesEventContext(
            user_id=random.randint(1, 50),
            reason=reason or template["reason"],
            affected_line_ids=[random.randint(1, 100) for _ in range(random.randint(1, 3))],
            gps_location=GPSLocation(
                lat=random.uniform(-23.6, -23.4),  # São Paulo metropolitan region
                long=random.uniform(-46.8, -46.5),
            ),
        ),
    )


# Stages of the happy flow (SALES_EVENT_LOG_TEMPLATES) already logged for an order sitting in a status,
# and how many it has once it reaches one. A refused payment logged only payment_refused, so the
# whole flow is still ahead of it.
_STAGES_LOGGED = {"open": 0, "partial_payment": 0, "partial_shipped": 4, "finalized": 5}
_STAGES_REACHED = {"partial_shipped": 4, "finalized": 5}


def transition_events(
    order_id: int,
    order_date: datetime | None,
    old_status: str | None,
    new_status: str | None,
    now: datetime | None = None,
) -> list[SalesOrderEventLogSchema]:
    """The events an order gains when its status changes after creation (the order mutator).

    Only the stages not logged yet: partial_shipped -> finalized adds just `delivered`, open ->
    finalized adds the whole flow, anything -> canceled adds `order_canceled`. [] when nothing
    changed or no stage is missing. The trail ends at `now` and starts no earlier than the order
    itself, so an order that sat open for weeks closes with a long, visible delay.
    """
    if old_status == new_status:
        return []
    if new_status in _STAGES_REACHED:
        templates = SALES_EVENT_LOG_TEMPLATES[
            _STAGES_LOGGED.get(old_status, 0) : _STAGES_REACHED[new_status]
        ]
    elif new_status == "canceled":
        templates = [ORDER_CANCELED_TEMPLATE]
    elif new_status == "partial_payment":
        templates = [PAYMENT_REFUSED_TEMPLATE]
    else:
        return []
    if not templates:
        return []

    now = now or datetime.now()
    latest = now - timedelta(seconds=1)  # event_date must not exceed the schema's created_at
    steps = [timedelta(hours=random.randint(2, 24)) for _ in templates[1:]]
    event_date = latest - sum(steps, timedelta())
    if isinstance(order_date, datetime):
        event_date = max(event_date, order_date.replace(tzinfo=None) + timedelta(minutes=1))

    events = []
    for i, template in enumerate(templates):
        events.append(
            make_event(
                order_id,
                template,
                min(event_date, latest),
                reason=f"{template['reason']} (status {old_status} -> {new_status})",
            )
        )
        if i < len(steps):
            event_date += steps[i]
    return events


def build_trail_events(
    orders: list[dict], now: datetime | None = None
) -> list[SalesOrderEventLogSchema]:
    """Builds each order's trail from its own order_status and order_date.

    `orders`: dicts with salesorder_id, order_date and order_status (the final rows, i.e. after
    chaos). Event dates start shortly after order_date and run forward, capped at `now` (recent
    orders cannot have events in the future).
    """
    now = now or datetime.now()
    latest = now - timedelta(seconds=1)  # event_date must not exceed the schema's created_at
    events: list[SalesOrderEventLogSchema] = []

    for order in orders:
        order_date = order.get("order_date")
        if not isinstance(order_date, datetime):
            continue  # chaos can null it
        trail = trail_for_status(order.get("order_status"))
        if not trail:
            continue

        event_date = order_date.replace(tzinfo=None) + timedelta(minutes=random.randint(1, 120))
        for template in trail:
            events.append(make_event(order["salesorder_id"], template, min(event_date, latest)))
            event_date += timedelta(hours=random.randint(2, 24))
    return events


async def seed_sales_eventlogs(
    count_orders: int, chaos_rate: float = 0.05, apply_chaos: bool = True
):
    """
    Seeder for Order Event Logs with Dimensional Integrity.
    Generates realistic event trails linked to REAL orders from the database.
    """
    async with AsyncSessionLocal() as session:
        # 1. Fetch real orders to link the events to. sales.salesorder is unbounded/partitioned
        # (past 1M rows) — a full-column load here scales with total order history, not this
        # run's work, same class of bug as sales_order.py's customer_ids (fixed 2026-08-17
        # with this same helper). sample_fk_ids already returns a bounded random sample, so
        # no further random.sample() is needed on top of it.
        selected_orders = await sample_fk_ids(
            session, SalesOrderModel.salesorder_id, limit=count_orders
        )

        if not selected_orders:
            print("⚠️ No order (SalesOrder) found in the database! Run the SalesOrder seeder first.")
            return

        service = SalesEventLogService(session)

        all_events = []

        now = datetime.now()

        for order_id in selected_orders:
            # Decide how many events this order had (1 to 5 stages)
            stages = random.randint(1, len(SALES_EVENT_LOG_TEMPLATES))

            # Base date going back 1 day up to EARLIEST_TRANSACTION_DATE
            base_date = now - timedelta(
                days=random.randint(1, (now - EARLIEST_TRANSACTION_DATE).days)
            )

            for i in range(stages):
                template = SALES_EVENT_LOG_TEMPLATES[i]

                # Each event occurs a few hours after the previous one to simulate a logistics flow
                # (capped at `now` so as not to violate the event_date <= created_at validation when
                # base_date is close to the present and the offsets accumulate past 24h)
                event_date = min(
                    base_date + timedelta(hours=i * random.randint(2, 24)),
                    now - timedelta(seconds=1),
                )

                event = SalesOrderEventLogSchema(
                    event_id=None,  # Auto-increment
                    order_id=order_id,
                    event_type=template["event_type"],
                    event_date=event_date,
                    event_data=SalesEventContext(
                        user_id=random.randint(1, 50),
                        reason=template["reason"],
                        affected_line_ids=[
                            random.randint(1, 100) for _ in range(random.randint(1, 3))
                        ],
                        gps_location=GPSLocation(
                            lat=random.uniform(
                                -23.6, -23.4
                            ),  # Simulating the São Paulo metropolitan region
                            long=random.uniform(-46.8, -46.5),
                        ),
                    ),
                )
                all_events.append(event)

        if apply_chaos:
            all_events = apply_eventlog_chaos(all_events, chaos_rate=chaos_rate)

        print(
            f"📈 Generating trails of {len(all_events)} events for {len(selected_orders)} real orders | chaos={chaos_rate:.2%}"
        )

        try:
            await service.process_bulk_events(all_events)
            await session.commit()
            print("✅ Seeder finished successfully!")
        except Exception as e:
            await session.rollback()
            print(f"❌ Error during load: {e}")
            raise RuntimeError(f"Sales event log seeding aborted: {e}") from e


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Seeder for Sales Event Logs (fan-out of real orders)"
    )
    parser.add_argument(
        "--orders", type=int, default=10, help="Number of orders to generate events for"
    )
    add_chaos_args(parser, default_chaos_rate=0.05)
    args = parser.parse_args()
    chaos_rate, apply_chaos = resolve_chaos_args(args, default_chaos_rate=0.05)

    asyncio.run(seed_sales_eventlogs(args.orders, chaos_rate=chaos_rate, apply_chaos=apply_chaos))
