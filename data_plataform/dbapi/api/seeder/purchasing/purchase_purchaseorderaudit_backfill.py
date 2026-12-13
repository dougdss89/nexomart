"""One-off backfill: give the purchase orders that have no audit trail the trail their status implies.

Until 2026-12-13 the audit seeder picked its pending headers with a watermark that never advanced
(see the docstring of seed_purchase_order_audit), so about 90% of the headers have no row in
purchasing.purchaseorderaudit. For each header without one this inserts the trail of its CURRENT
status, with the same table as the seeder (api/samples/purchase_audit.py): pending -> created,
waiting_approval -> + submitted, approved/shipped -> + approved, rejected -> + rejected,
completed -> + approved, closed, canceled -> created, canceled.

created_at is the batch time and the actions of one trail are 1 ms apart, the last at the batch
time. The table is partitioned by created_at with a 45-day retention, so a historical value would
need a historical partition and would be dropped; and the seeder's next watermark is the newest
audit created_at, so every header created before this run counts as audited. The trails therefore
land in the current monthly partition and age out with it.

Headers are walked by (created_at, purchaseorderheader_id), one transaction per batch, and a header
is skipped when it already has any audit row, so the run can be stopped, resumed or repeated (run it
once more at the end to catch headers created while it ran).

    set -a; source configs/secrets.env; set +a
    cd dbapi
    PYTHONPATH=. uv run python api/seeder/purchasing/purchase_purchaseorderaudit_backfill.py --dry-run
    PYTHONPATH=. uv run python api/seeder/purchasing/purchase_purchaseorderaudit_backfill.py --max-headers 100000
    PYTHONPATH=. uv run python api/seeder/purchasing/purchase_purchaseorderaudit_backfill.py
"""

import argparse
import asyncio
import os
import time

import asyncpg
from api.samples.purchase_audit import (
    APPROVER_ACTIONS,
    OBS_BY_ACTION,
    TRAIL_BY_STATUS,
)

MANAGEMENT_KEYWORDS = ["gerente", "manager", "diretor", "director", "chief"]

HEADER_PENDING = """
SELECT h.purchaseorderheader_id AS hid, lower(btrim(h.status)) AS st
FROM purchasing.purchaseorderheader h
WHERE (h.created_at, h.purchaseorderheader_id) > ($1, $2)
  AND (h.created_at, h.purchaseorderheader_id) <= ($3, $4)
  AND NOT EXISTS (
      SELECT 1 FROM purchasing.purchaseorderaudit a
      WHERE a.purchaseorderheader_id = h.purchaseorderheader_id
  )
"""

INSERT_TRAILS = f"""
WITH trail_map AS (
    SELECT status_key, ord, action
    FROM unnest($5::text[], $6::int[], $7::text[]) AS m(status_key, ord, action)
),
obs_map AS (
    SELECT action, obs FROM unnest($8::text[], $9::text[]) AS o(action, obs)
),
batch AS ({HEADER_PENDING}),
who AS MATERIALIZED (
    SELECT hid, st,
           ($10::int[])[1 + floor(random() * cardinality($10::int[]))::int] AS requester_id,
           ($11::int[])[1 + floor(random() * cardinality($11::int[]))::int] AS approver_id
    FROM batch
),
steps AS (
    SELECT w.hid, w.requester_id, w.approver_id, m.ord, m.action
    FROM who w JOIN trail_map m ON m.status_key = w.st
    UNION ALL
    -- a status the table does not know only gets `created`
    SELECT hid, requester_id, approver_id, 1, 'created'
    FROM who WHERE st NOT IN (SELECT status_key FROM trail_map)
),
sized AS (
    SELECT s.*, count(*) OVER (PARTITION BY hid) AS n FROM steps s
)
INSERT INTO purchasing.purchaseorderaudit
    (purchaseorderheader_id, action, employee_id, obs, created_at, updated_at,
     is_active, row_version, row_guid)
SELECT s.hid,
       s.action,
       CASE WHEN s.action = ANY($12::text[]) THEN s.approver_id ELSE s.requester_id END,
       o.obs,
       now() - (s.n - s.ord) * interval '1 millisecond',
       now() - (s.n - s.ord) * interval '1 millisecond',
       true, 1, gen_random_uuid()
FROM sized s JOIN obs_map o ON o.action = s.action
"""

COUNT_PENDING = f"""
SELECT st, count(*) AS headers
FROM ({HEADER_PENDING}) p
GROUP BY 1 ORDER BY 2 DESC
"""

NEXT_BOUND = """
SELECT created_at, purchaseorderheader_id
FROM purchasing.purchaseorderheader
WHERE (created_at, purchaseorderheader_id) > ($1, $2)
ORDER BY created_at, purchaseorderheader_id
OFFSET $3 LIMIT 1
"""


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
        employees = [
            r[0] for r in await conn.fetch("SELECT employee_id FROM humanresources.employee")
        ]
        managers = [
            r[0]
            for r in await conn.fetch(
                "SELECT e.employee_id FROM humanresources.employee e "
                "JOIN humanresources.jobrole j ON j.jobrole_id = e.jobrole_id "
                "WHERE j.job_title ILIKE ANY($1::text[])",
                [f"%{kw}%" for kw in MANAGEMENT_KEYWORDS],
            )
        ]
        approvers = managers or employees
        print(f"{len(employees):,} employees, {len(managers):,} managers")

        map_status = [s for s, trail in TRAIL_BY_STATUS.items() for _ in trail]
        map_ord = [i + 1 for trail in TRAIL_BY_STATUS.values() for i in range(len(trail))]
        map_action = [a.value for trail in TRAIL_BY_STATUS.values() for a in trail]
        obs_action = [a.value for a in OBS_BY_ACTION]
        obs_text = list(OBS_BY_ACTION.values())
        approver_actions = [a.value for a in APPROVER_ACTIONS]

        lo_created = await conn.fetchval("SELECT '-infinity'::timestamptz")
        lo_id = ""
        hi_far = await conn.fetchval("SELECT 'infinity'::timestamptz")

        if args.dry_run:
            rows = await conn.fetch(COUNT_PENDING, lo_created, lo_id, hi_far, "\U0010ffff")
            total_rows = 0
            for r in rows:
                n = len(TRAIL_BY_STATUS.get(r["st"], (None,)))
                total_rows += r["headers"] * n
                print(f"  {r['st']:<18} {r['headers']:>12,} headers x {n} actions")
            print(f"  total: ~{total_rows:,} audit rows (dry run, nothing written)")
            return

        total_headers = total_rows = batches = 0
        run_start = time.time()
        while True:
            t1 = time.time()
            bound = await conn.fetchrow(NEXT_BOUND, lo_created, lo_id, args.batch_headers - 1)
            last = bound is None
            hi_created, hi_id = (hi_far, "\U0010ffff") if last else (bound[0], bound[1])
            async with conn.transaction():
                tag = await conn.execute(
                    INSERT_TRAILS,
                    lo_created,
                    lo_id,
                    hi_created,
                    hi_id,
                    map_status,
                    map_ord,
                    map_action,
                    obs_action,
                    obs_text,
                    employees,
                    approvers,
                    approver_actions,
                )
            n = inserted_rows(tag)
            batches += 1
            total_rows += n
            total_headers += args.batch_headers if not last else 0
            elapsed = time.time() - t1
            print(
                f"  batch {batches:>3} up to {hi_created}: {n:>9,} audit rows in {elapsed:5.1f}s "
                f"({n / elapsed if elapsed else 0:>8,.0f}/s) | run total {total_rows:,}"
            )
            if last:
                break
            lo_created, lo_id = hi_created, hi_id
            if args.max_headers and batches * args.batch_headers >= args.max_headers:
                print(f"Stopped at --max-headers {args.max_headers:,}.")
                break
            if args.sleep:
                await asyncio.sleep(args.sleep)

        print(
            f"Done: {total_rows:,} audit rows in {batches} batches, {time.time() - run_start:.0f}s"
        )
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Backfill purchasing.purchaseorderaudit for headers that have no trail"
    )
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5433, help="published Postgres port")
    parser.add_argument("--database", default="nexomarket_db")
    parser.add_argument(
        "--batch-headers", type=int, default=500_000, help="headers scanned per transaction"
    )
    parser.add_argument(
        "--max-headers", type=int, default=0, help="stop after scanning this many headers (0 = all)"
    )
    parser.add_argument("--sleep", type=float, default=0.0, help="pause between batches, seconds")
    parser.add_argument("--dry-run", action="store_true", help="only count what would be inserted")
    asyncio.run(main(parser.parse_args()))
