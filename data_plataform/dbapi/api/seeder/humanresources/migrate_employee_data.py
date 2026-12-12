"""One-shot migration: bring existing humanresources.employee rows up to the current rules.

Rows seeded before api/samples/employee.py have no manager, a fixed birthdate, no terminations,
random salaries and CPFs, BRL everywhere and, in countries without states, a state borrowed from
another country. This rewrites every row with the same rules the seeder now uses, makes
state_province_id nullable, and sets updated_at = now() so incremental ingestion re-lands the rows.

employee_id, names, country (except the CEO's, US), department and row_guid are kept. Job roles are
redrawn to give the org a pyramid shape with a single CEO (the lowest employee_id). hire_date is
kept unless it is the old fixed 2022-01-01.

Runs in one transaction. Connects straight to Postgres with asyncpg (host port 5433):

    set -a; source configs/secrets.env; set +a
    cd dbapi && uv run python api/seeder/humanresources/migrate_employee_data.py --dry-run
    cd dbapi && uv run python api/seeder/humanresources/migrate_employee_data.py
"""

import argparse
import asyncio
import json
import os
import random
from datetime import date, timedelta

import asyncpg
from api.samples import employee as rules

LEGACY_HIRE_DATE = date(2022, 1, 1)  # every row seeded before 2026-09-05

COLUMNS = {
    "employee_id": "int",
    "jobrole_id": "int",
    "department_id": "int",
    "manager_id": "int",
    "country_id": "int",
    "state_province_id": "int",
    "local_currency": "text",
    "nationalidnumber": "text",
    "loginid": "text",
    "email": "text",
    "birthdate": "date",
    "hire_date": "date",
    "enddate": "date",
    "role_attributes": "jsonb",
    "current_salary": "numeric(19,4)",
    "is_active": "boolean",
}


def build_rows(employees, jobs, country_codes, states_by_country, executive_dept, us_id, today):
    grouped_titles = rules.titles_by_level(jobs)
    ceo_id = employees[0]["employee_id"]
    rows, levels = [], []
    managers: dict[int, list[int]] = {}

    for emp in employees:
        is_ceo = emp["employee_id"] == ceo_id
        title = rules.CEO_TITLE if is_ceo else rules.pick_title(grouped_titles)
        # Rows already soft-deleted by the mutator are people who left: staff with an enddate.
        has_left = not emp["is_active"] and not is_ceo
        if has_left:
            title = random.choice(grouped_titles[rules.STAFF])
        level = rules.job_level(title)
        job = jobs[title]

        hire_date = emp["hire_date"]
        if is_ceo:
            hire_date = rules.EARLIEST_HIRE_DATE
        elif hire_date == LEGACY_HIRE_DATE:
            hire_date = rules.draw_hire_date(today)

        if has_left:
            enddate = hire_date + timedelta(days=random.randint(0, (today - hire_date).days))
        else:
            enddate = rules.draw_enddate(level, hire_date, today)

        country_id = us_id if is_ceo else emp["country_id"]
        states = states_by_country.get(country_id)
        if not states:
            state_id = None
        elif emp["state_province_id"] in states:
            state_id = emp["state_province_id"]
        else:
            state_id = random.choice(states)

        loginid, email = rules.login_and_email(emp["first_name"], emp["last_name"])
        cpf, email = rules.corrupt_contact(rules.valid_cpf(), email)
        local_currency = rules.currency_for(country_codes[country_id])

        rows.append(
            {
                "employee_id": emp["employee_id"],
                "jobrole_id": job["jobrole_id"],
                "department_id": executive_dept if is_ceo else emp["department_id"],
                "manager_id": None,
                "country_id": country_id,
                "state_province_id": state_id,
                "local_currency": local_currency,
                "nationalidnumber": cpf,
                "loginid": loginid,
                "email": email,
                "birthdate": rules.draw_birthdate(hire_date),
                "hire_date": hire_date,
                "enddate": enddate,
                "role_attributes": json.dumps(rules.role_attributes(title)),
                "current_salary": rules.to_local(
                    rules.draw_salary(job["min_salary"], job["max_salary"]), local_currency
                ),
                "is_active": enddate is None,
            }
        )
        levels.append(level)
        if level < rules.STAFF:
            managers.setdefault(level, []).append(emp["employee_id"])

    # Second pass: every manager is known now. pick_manager() only looks upwards, so no cycles.
    for row, level in zip(rows, levels, strict=True):
        row["manager_id"] = rules.pick_manager(level, managers)
    return rows


async def main(args) -> None:
    conn = await asyncpg.connect(
        host=args.host,
        port=args.port,
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        database=args.database,
    )
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.execute("SET LOCAL timezone = 'UTC'")
        # Takes an exclusive lock until commit, so no seeder run can interleave.
        await conn.execute(
            "ALTER TABLE humanresources.employee ALTER COLUMN state_province_id DROP NOT NULL"
        )
        jobs = {
            r["job_title"]: r
            for r in await conn.fetch(
                "SELECT jobrole_id, job_title, min_salary, max_salary "
                "FROM humanresources.jobrole WHERE is_current"
            )
        }
        country_codes = {
            r["country_id"]: r["country_code"].strip().upper()
            for r in await conn.fetch("SELECT country_id, country_code FROM person.countryregion")
        }
        states_by_country: dict[int, list[int]] = {}
        for r in await conn.fetch(
            "SELECT state_province_id, country_id FROM person.stateprovince ORDER BY 1"
        ):
            states_by_country.setdefault(r["country_id"], []).append(r["state_province_id"])
        executive_dept = await conn.fetchval(
            "SELECT department_id FROM humanresources.department "
            "WHERE department_name = 'executive' ORDER BY 1 LIMIT 1"
        )
        us_id = next(cid for cid, code in country_codes.items() if code == "US")

        employees = await conn.fetch(
            "SELECT employee_id, first_name, last_name, department_id, country_id, "
            "state_province_id, hire_date::date AS hire_date, is_active "
            "FROM humanresources.employee ORDER BY employee_id"
        )
        print(f"read {len(employees):,} employees")
        rows = build_rows(
            employees, jobs, country_codes, states_by_country, executive_dept, us_id, date.today()
        )

        ddl = ", ".join(f"{name} {kind}" for name, kind in COLUMNS.items())
        await conn.execute(f"CREATE TEMP TABLE tmp_employee ({ddl}) ON COMMIT DROP")
        await conn.copy_records_to_table(
            "tmp_employee",
            records=[tuple(row[c] for c in COLUMNS) for row in rows],
            columns=list(COLUMNS),
        )
        assignments = ", ".join(f"{c} = t.{c}" for c in COLUMNS if c != "employee_id")
        status = await conn.execute(
            f"UPDATE humanresources.employee e SET {assignments}, updated_at = now(), "
            "row_version = e.row_version + 1 FROM tmp_employee t WHERE e.employee_id = t.employee_id"
        )
        print(f"updated {int(status.split()[-1]):,} rows")

        if args.dry_run:
            await tx.rollback()
            print("dry run: rolled back")
        else:
            await tx.commit()
            print("committed")
    except BaseException:
        await tx.rollback()
        raise
    finally:
        await conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=5433)
    parser.add_argument("--database", default="nexomarket_db")
    parser.add_argument("--dry-run", action="store_true", help="run everything, then roll back")
    asyncio.run(main(parser.parse_args()))
