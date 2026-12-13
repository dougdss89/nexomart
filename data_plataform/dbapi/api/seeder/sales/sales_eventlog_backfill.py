"""One-off backfill: give old orders the event trail they would have had at creation.

Orders created before the trail was written with the order (2026-12-12) have no rows in
sales.ordereventlog. For each order that has none, this adds the trail implied by its CURRENT
status, with the same rules as `trail_for_status` / `build_trail_events` in sales_eventlog.py:

    finalized        payment_approved .. delivered (5 events)
    partial_shipped  payment_approved .. in_transit (4 events)
    canceled         0-2 early stages, then order_canceled
    partial_payment  payment_refused
    open             nothing (the enum has no "order created" event)

It does not touch sales.salesorder: statuses and dates stay as they are, so orders that are still
open or partial stay without a closing event.

The events are generated inside Postgres (INSERT ... SELECT) because ~200M rows through Python and
Pydantic would take hours. Orders are walked by salesorder_id range, one transaction per range, so
the run can be stopped and resumed: orders that already have events are skipped. Event dates start
1-120 minutes after order_date, advance 2-24 hours per stage and are capped at now() - 1 second.
created_at is now(), like every other seeded row, so the next ingestion run lands all of them.

    set -a; source configs/secrets.env; set +a
    cd dbapi
    uv run python api/seeder/sales/sales_eventlog_backfill.py --dry-run
    uv run python api/seeder/sales/sales_eventlog_backfill.py --max-events 300000
    uv run python api/seeder/sales/sales_eventlog_backfill.py
"""

import argparse
import asyncio
import os
import re
import time

import asyncpg
from api.samples.sales_eventlog import (
    ORDER_CANCELED_TEMPLATE,
    PAYMENT_REFUSED_TEMPLATE,
    SALES_EVENT_LOG_TEMPLATES,
)

BACKFILL_STATUSES = ("finalized", "partial_shipped", "canceled", "partial_payment")

# Orders of the happy flow each status went through (the flow is SALES_EVENT_LOG_TEMPLATES).
STAGES_FINALIZED = len(SALES_EVENT_LOG_TEMPLATES)
STAGES_PARTIAL_SHIPPED = STAGES_FINALIZED - 1  # everything up to in_transit

INSERT_TRAILS = f"""
WITH flow AS (
    SELECT event_type, reason, ord
    FROM unnest($3::text[], $4::text[]) WITH ORDINALITY AS u(event_type, reason, ord)
),
terminal AS (
    SELECT event_type, reason FROM unnest($5::text[], $6::text[]) AS u(event_type, reason)
),
batch AS (
    SELECT o.salesorder_id, o.order_date, o.order_status
    FROM sales.salesorder o
    WHERE o.salesorder_id >= $1 AND o.salesorder_id < $2
      AND o.order_status IN {BACKFILL_STATUSES}
      AND o.order_date IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM _has_events h WHERE h.salesorder_id = o.salesorder_id)
),
plan AS MATERIALIZED (
    SELECT salesorder_id, order_date,
           CASE order_status
               WHEN 'finalized' THEN {STAGES_FINALIZED}
               WHEN 'partial_shipped' THEN {STAGES_PARTIAL_SHIPPED}
               WHEN 'canceled' THEN floor(random() * 3)::int
               ELSE 0
           END AS n_flow,
           CASE order_status
               WHEN 'canceled' THEN '{ORDER_CANCELED_TEMPLATE["event_type"]}'
               WHEN 'partial_payment' THEN '{PAYMENT_REFUSED_TEMPLATE["event_type"]}'
           END AS terminal_type,
           order_date + (1 + floor(random() * 120)) * interval '1 minute' AS first_at
    FROM batch
),
stages AS (
    SELECT p.salesorder_id, p.first_at, f.ord, f.event_type, f.reason
    FROM plan p JOIN flow f ON f.ord <= p.n_flow
    UNION ALL
    SELECT p.salesorder_id, p.first_at, p.n_flow + 1, t.event_type, t.reason
    FROM plan p JOIN terminal t ON t.event_type = p.terminal_type
),
timed AS (
    SELECT s.*,
           (2 + floor(random() * 23))::int AS step_hours,
           1 + floor(random() * 3)::int AS n_lines,
           1 + floor(random() * 100)::int AS line_1,
           1 + floor(random() * 100)::int AS line_2,
           1 + floor(random() * 100)::int AS line_3
    FROM stages s
),
dated AS (
    SELECT t.*,
           t.first_at + COALESCE(
               sum(t.step_hours) OVER (
                   PARTITION BY t.salesorder_id ORDER BY t.ord
                   ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
               ), 0
           ) * interval '1 hour' AS raw_event_at
    FROM timed t
)
INSERT INTO __TARGET__
    (salesorder_id, event_type, event_date, event_data, created_at, is_active, row_version, row_guid)
SELECT d.salesorder_id,
       d.event_type,
       LEAST(d.raw_event_at, now() - interval '1 second'),
       jsonb_build_object(
           'reason', d.reason,
           'user_id', 1 + floor(random() * 50)::int,
           'gps_location', jsonb_build_object(
               'lat', -23.6 + random() * 0.2,
               'long', -46.8 + random() * 0.3
           ),
           'affected_line_ids', CASE d.n_lines
               WHEN 1 THEN jsonb_build_array(d.line_1)
               WHEN 2 THEN jsonb_build_array(d.line_1, d.line_2)
               ELSE jsonb_build_array(d.line_1, d.line_2, d.line_3)
           END
       ),
       now(), true, 1, gen_random_uuid()
FROM dated d
"""

COUNT_PENDING = f"""
SELECT o.order_status, count(*) AS orders
FROM sales.salesorder o
WHERE o.order_status IN {BACKFILL_STATUSES}
  AND o.order_date IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM _has_events h WHERE h.salesorder_id = o.salesorder_id)
GROUP BY 1 ORDER BY 2 DESC
"""

# Average events per order for each status, to size the run before it starts.
EVENTS_PER_ORDER = {
    "finalized": STAGES_FINALIZED,
    "partial_shipped": STAGES_PARTIAL_SHIPPED,
    "canceled": 2.0,  # 0-2 early stages (mean 1) plus order_canceled
    "partial_payment": 1,
}


def inserted_rows(status: str) -> int:
    """asyncpg returns the command tag, e.g. 'INSERT 0 123456'."""
    return int(status.split()[-1])


async def main(args: argparse.Namespace) -> None:
    conn = await asyncpg.connect(
        host=args.host,
        port=args.port,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        database=args.database,
    )
    try:
        print("Listing the orders that already have events...")
        t0 = time.time()
        await conn.execute(
            "CREATE TEMP TABLE _has_events AS "
            "SELECT DISTINCT salesorder_id FROM sales.ordereventlog"
        )
        await conn.execute("CREATE UNIQUE INDEX ON _has_events (salesorder_id)")
        await conn.execute("ANALYZE _has_events")
        have = await conn.fetchval("SELECT count(*) FROM _has_events")
        print(f"  {have:,} orders have events ({time.time() - t0:.0f}s)")

        if args.dry_run:
            rows = await conn.fetch(COUNT_PENDING)
            total_events = 0
            for r in rows:
                est = int(r["orders"] * EVENTS_PER_ORDER[r["order_status"]])
                total_events += est
                print(f"  {r['order_status']:<16} {r['orders']:>12,} orders -> ~{est:>13,} events")
            print(f"  total: ~{total_events:,} events (dry run, nothing written)")
            return

        lo_id, hi_id = await conn.fetchrow(
            "SELECT min(salesorder_id), max(salesorder_id) FROM sales.salesorder"
        )
        start = max(args.start_id, lo_id)
        flow = SALES_EVENT_LOG_TEMPLATES
        flow_types = [t["event_type"] for t in flow]
        flow_reasons = [t["reason"] for t in flow]
        terminal = [ORDER_CANCELED_TEMPLATE, PAYMENT_REFUSED_TEMPLATE]
        terminal_types = [t["event_type"] for t in terminal]
        terminal_reasons = [t["reason"] for t in terminal]

        total_events, batches = 0, 0
        run_start = time.time()
        print(f"Walking salesorder_id {start:,} .. {hi_id:,} in steps of {args.id_step:,}")

        lo = start
        while lo <= hi_id:
            hi = lo + args.id_step
            t1 = time.time()
            async with conn.transaction():
                tag = await conn.execute(
                    INSERT_TRAILS.replace("__TARGET__", args.target_table),
                    lo,
                    hi,
                    flow_types,
                    flow_reasons,
                    terminal_types,
                    terminal_reasons,
                )
            n = inserted_rows(tag)
            total_events += n
            batches += 1
            elapsed = time.time() - t1
            rate = n / elapsed if elapsed else 0
            print(
                f"  ids {lo:>11,}..{hi:>11,}: {n:>9,} events in {elapsed:5.1f}s "
                f"({rate:>8,.0f}/s) | run total {total_events:,}"
            )
            lo = hi
            if args.max_events and total_events >= args.max_events:
                print(f"Stopped at --max-events {args.max_events:,}. Resume with --start-id {lo}")
                break
            if args.sleep:
                await asyncio.sleep(args.sleep)

        print(
            f"Done: {total_events:,} events in {batches} batches, "
            f"{time.time() - run_start:.0f}s. Last range ended before id {lo:,}."
        )
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Backfill sales.ordereventlog for orders that have no trail"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5433, help="published Postgres port")
    parser.add_argument("--database", default="nexomarket_db")
    parser.add_argument(
        "--id-step", type=int, default=200_000, help="salesorder_id span per transaction"
    )
    parser.add_argument(
        "--max-events", type=int, default=0, help="stop after this many events (0 = no limit)"
    )
    parser.add_argument("--start-id", type=int, default=0, help="first salesorder_id to visit")
    parser.add_argument("--sleep", type=float, default=0.0, help="pause between batches, seconds")
    parser.add_argument(
        "--target-table",
        default="sales.ordereventlog",
        type=lambda v: v
        if re.fullmatch(r"[a-z_]+\.[a-z_]+", v)
        else parser.error("bad table name"),
        help="schema.table to insert into (a copy of the event log, for benchmarks)",
    )
    parser.add_argument("--dry-run", action="store_true", help="only count what would be inserted")
    asyncio.run(main(parser.parse_args()))
