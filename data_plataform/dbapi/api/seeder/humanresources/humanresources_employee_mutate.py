import asyncio
from datetime import UTC, date, datetime, time

from api.database import AsyncSessionLocal
from api.models.humanresources.department import HumanResourcesDepartmentModel  # noqa: F401
from api.models.humanresources.employee import HumanResourcesEmployeeModel
from api.models.humanresources.jobrole import HumanResourcesJobRoleModel
from api.models.person.country_region import CountryRegionModel  # noqa: F401
from api.models.person.state_province import StateProvinceModel  # noqa: F401
from api.samples import employee as rules
from api.utils.cli_common import build_parser
from api.utils.mutator_common import (
    add_mutation_args,
    bulk_update,
    resolve_mutation_args,
    sample_active_pks,
    split_for_mutation,
)
from sqlalchemy import select

# The four imports above are unused directly in this file but required: employee has FKs to
# all of them (jobrole, department, person.countryregion, person.stateprovince), and SQLAlchemy
# only registers a model's Table on Base.metadata once that model class has actually been
# imported somewhere in the process. The bulk UPDATE needs every FK target
# resolvable to sort tables, so skipping any of these raises `NoReferencedTableError` at
# runtime (confirmed live 2026-09-04) rather than at import time — the regular (non-mutate)
# humanresources_employee.py seeder already imports all four for the same reason.

SCHEMA_NAME = "humanresources"
TABLE_NAME = "humanresources.employee"
# Never a hard delete: employees are referenced by purchaseorderaudit (approver) and by other
# employees (manager_id). A "delete" here is a termination: enddate + is_active=false.


async def mutate(count: int, delete_ratio: float, batch_size: int):
    """Salary changes inside the job role band, plus a few terminations (staff only)."""
    async with AsyncSessionLocal() as session:
        pk_rows = await sample_active_pks(session, HumanResourcesEmployeeModel, limit=count)
        if not pk_rows:
            print(f"{TABLE_NAME}: no active rows found to mutate")
            return
        update_rows, delete_rows = split_for_mutation(pk_rows, delete_ratio)

        result = await session.execute(
            select(
                HumanResourcesEmployeeModel.employee_id,
                HumanResourcesEmployeeModel.local_currency,
                HumanResourcesJobRoleModel.job_title,
                HumanResourcesJobRoleModel.min_salary,
                HumanResourcesJobRoleModel.max_salary,
            )
            .join(
                HumanResourcesJobRoleModel,
                HumanResourcesJobRoleModel.jobrole_id == HumanResourcesEmployeeModel.jobrole_id,
            )
            .where(HumanResourcesEmployeeModel.employee_id.in_([r["employee_id"] for r in pk_rows]))
        )
        jobs = {row.employee_id: row for row in result.all()}

        for row in update_rows:
            job = jobs[row["employee_id"]]
            row["current_salary"] = rules.to_local(
                rules.draw_salary(job.min_salary, job.max_salary), job.local_currency
            )

        today = datetime.combine(date.today(), time.min, tzinfo=UTC)
        terminations = [
            {**row, "enddate": today, "is_active": False, "updated_at": datetime.now(UTC)}
            for row in delete_rows
            if rules.job_level(jobs[row["employee_id"]].job_title) == rules.STAFF
        ]

        updated = await bulk_update(
            session, HumanResourcesEmployeeModel, update_rows, batch_size=batch_size
        )
        terminated = await bulk_update(
            session, HumanResourcesEmployeeModel, terminations, batch_size=batch_size
        )
        print(f"{TABLE_NAME}: {updated:,} salaries updated, {terminated:,} terminated")


if __name__ == "__main__":
    parser = build_parser(f"CDC mutation seeder (UPDATE/DELETE) for {TABLE_NAME}")
    add_mutation_args(parser, schema=SCHEMA_NAME, table=TABLE_NAME)
    args = parser.parse_args()
    count, delete_ratio, batch_size = resolve_mutation_args(
        args, schema=SCHEMA_NAME, table=TABLE_NAME
    )
    asyncio.run(mutate(count, delete_ratio, batch_size))
