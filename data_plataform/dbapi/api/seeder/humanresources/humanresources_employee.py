import asyncio
import os
import random
import sys
import uuid
from datetime import date, datetime

from api.database import AsyncSessionLocal
from api.models.humanresources.department import HumanResourcesDepartmentModel
from api.models.humanresources.employee import HumanResourcesEmployeeModel

# Modelos
from api.models.humanresources.jobrole import HumanResourcesJobRoleModel
from api.models.person.country_region import CountryRegionModel
from api.models.person.state_province import StateProvinceModel
from api.samples import employee as rules
from api.schemas.humanresources.humanresources_employee import EmployeeSchema
from api.utils.cli_common import (
    add_volume_args,
    build_parser,
    resolve_volume_args,
    stamp_dimension_history,
)
from api.utils.quarantine import get_quarantine, physical_gate
from sqlalchemy import insert, select

# Adjust path to import API modules
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../")))

SCHEMA_NAME = "humanresources"
TABLE_NAME = "humanresources.employee"


async def load_active_managers(session) -> dict[int, list[int]]:
    """employee_id of everyone who can have reports today, grouped by hierarchy level."""
    result = await session.execute(
        select(HumanResourcesEmployeeModel.employee_id, HumanResourcesJobRoleModel.job_title)
        .join(
            HumanResourcesJobRoleModel,
            HumanResourcesJobRoleModel.jobrole_id == HumanResourcesEmployeeModel.jobrole_id,
        )
        .where(
            HumanResourcesEmployeeModel.is_active.is_(True),
            HumanResourcesEmployeeModel.enddate.is_(None),
            HumanResourcesJobRoleModel.job_title.regexp_match(
                "^(Chief|Diretor|Gerente|Coordenador)"
            ),
        )
    )
    managers: dict[int, list[int]] = {}
    for employee_id, title in result.all():
        managers.setdefault(rules.job_level(title), []).append(employee_id)
    return managers


async def seed_humanresources_employees(
    count: int = 50, chaos_rate: float = 0.0, batch_size: int = 10_000, apply_chaos: bool = False
):
    """Runs the employee load with full dimensional integrity.

    The anomalies have fixed rates defined in api/samples/employee.py (salary outside the band,
    invalid CPF or e-mail); chaos_rate/apply_chaos are accepted only to keep the CLI uniform with
    the other volume-driven seeders.
    """
    async with AsyncSessionLocal() as session:
        # 1. Fetch base records (Dimensional Integrity). Only the current version of each role.
        jobs = {
            row.job_title: row
            for row in (
                await session.execute(
                    select(
                        HumanResourcesJobRoleModel.jobrole_id,
                        HumanResourcesJobRoleModel.job_title,
                        HumanResourcesJobRoleModel.min_salary,
                        HumanResourcesJobRoleModel.max_salary,
                    ).where(HumanResourcesJobRoleModel.is_current.is_(True))
                )
            ).all()
        }
        depts = {
            row[1]: row[0]
            for row in (
                await session.execute(
                    select(
                        HumanResourcesDepartmentModel.department_id,
                        HumanResourcesDepartmentModel.department_name,
                    )
                )
            ).all()
        }
        countries = {
            row[1].strip().upper(): row[0]
            for row in (
                await session.execute(
                    select(CountryRegionModel.country_id, CountryRegionModel.country_code)
                )
            ).all()
        }

        # Map of states by country
        states_result = (
            await session.execute(
                select(StateProvinceModel.state_province_id, StateProvinceModel.country_id)
            )
        ).all()
        states_by_country = {}
        for row in states_result:
            states_by_country.setdefault(row[1], []).append(row[0])

        if not jobs or not depts or not countries:
            print("⚠️ Base tables (Jobs, Depts, Geography) are empty! Run the base seeders first.")
            return

        grouped_titles = rules.titles_by_level(jobs)
        managers = await load_active_managers(session)
        today = date.today()

        print(f"📣 Generating Corporate Hierarchy | {count:,} employees...")

        q = get_quarantine("humanresources.employee")

        def build_employee(title: str, dept: str, country_code: str):
            job = jobs[title]
            level = rules.job_level(title)
            cid = countries[country_code]
            states = states_by_country.get(cid)
            local_currency = rules.currency_for(country_code)

            first = rules.fake.first_name()
            last = rules.fake.last_name()
            loginid, email = rules.login_and_email(first, last)
            hire_date = (
                rules.EARLIEST_HIRE_DATE if level == rules.CEO else rules.draw_hire_date(today)
            )
            enddate = rules.draw_enddate(level, hire_date, today)

            payload = {
                "employee_id": 1,  # placeholder for Pydantic validation (gt=0); removed before insert
                "first_name": first,
                "last_name": last,
                "nationalidnumber": rules.valid_cpf(),
                "loginid": loginid,
                "email": email,
                "birthdate": rules.draw_birthdate(hire_date),
                "hire_date": hire_date,
                "enddate": enddate,
                "jobrole_id": job.jobrole_id,
                "department_id": depts.get(dept, random.choice(list(depts.values()))),
                "manager_id": None,  # assigned level by level right before the insert
                "country_id": cid,
                # None for countries without states: borrowing another country's state would
                # create an artificial state/country mismatch
                "state_province_id": random.choice(states) if states else None,
                "local_currency": local_currency,
                "role_attributes": rules.role_attributes(title),
                "current_salary": rules.to_local(
                    rules.draw_salary(job.min_salary, job.max_salary), local_currency
                ),
                "is_current": True,
                "created_at": datetime.now(),
                "updated_at": datetime.now(),
                "is_active": enddate is None,
                "row_guid": uuid.uuid4(),
            }
            with q.row(payload):
                row = EmployeeSchema(**payload).model_dump()
                row.pop("employee_id", None)  # let the database's autoincrement take over
                row["nationalidnumber"], row["email"] = rules.corrupt_contact(
                    row["nationalidnumber"], row["email"]
                )
                return level, row
            return None  # quarantined

        batch: list[tuple[int, dict]] = []
        if not managers.get(rules.CEO) and count > 0:
            if (ceo := build_employee(rules.CEO_TITLE, "executive", "US")) is not None:
                batch.append(ceo)

        while len(batch) < count:
            if (
                emp := build_employee(
                    rules.pick_title(grouped_titles),
                    random.choice(list(depts.keys())),
                    random.choice(list(countries.keys())),
                )
            ) is not None:
                batch.append(emp)

        q.finish()

        inserted = 0
        try:
            # Top of the org first, so each level can report to ids that already exist.
            for level in sorted({level for level, _ in batch}):
                rows = [row for lv, row in batch if lv == level]
                for row in rows:
                    row["manager_id"] = rules.pick_manager(level, managers)
                rows = physical_gate(HumanResourcesEmployeeModel, rows)
                stamp_dimension_history(rows)  # backdate created_at so the landing spans 2020->now
                for i in range(0, len(rows), batch_size):
                    result = await session.execute(
                        insert(HumanResourcesEmployeeModel)
                        .values(rows[i : i + batch_size])
                        .returning(HumanResourcesEmployeeModel.employee_id)
                    )
                    ids = result.scalars().all()
                    inserted += len(ids)
                    if level < rules.STAFF:
                        managers.setdefault(level, []).extend(ids)
            await session.commit()
            print(f"✅ {inserted} Employees seeded successfully!")
        except Exception as e:
            await session.rollback()
            print(f"❌ Error seeding employees: {e}")
            raise RuntimeError(f"Employee seeding aborted: {e}") from e


if __name__ == "__main__":
    parser = build_parser(f"Dynamic seeder for {TABLE_NAME}")
    add_volume_args(parser, schema=SCHEMA_NAME, table=TABLE_NAME)
    args = parser.parse_args()
    count, chaos_rate, apply_chaos, batch_size = resolve_volume_args(
        args, schema=SCHEMA_NAME, table=TABLE_NAME
    )

    asyncio.run(
        seed_humanresources_employees(
            count=count, chaos_rate=chaos_rate, batch_size=batch_size, apply_chaos=apply_chaos
        )
    )
