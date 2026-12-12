# ruff: noqa: E402
from datetime import date
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession

from spark.src.domains.humanresources.rules.employeeage import EmployeeAgeTransformer
from spark.src.domains.humanresources.rules.employeecompensation import (
    EmployeeCompensationTransformer,
)
from spark.src.domains.humanresources.rules.employeecurrency import (
    EmployeeCurrencyTransformer,
)
from spark.src.domains.humanresources.rules.employeegeography import (
    EmployeeGeographyTransformer,
)
from spark.src.domains.humanresources.rules.employeehierarchy import (
    EmployeeHierarchyTransformer,
)
from spark.src.domains.humanresources.rules.employeeorg import EmployeeOrgTransformer
from spark.src.domains.humanresources.rules.employeequality import (
    EmployeeQualityTransformer,
)
from spark.src.domains.humanresources.rules.employeetenure import (
    EmployeeTenureTransformer,
)
from spark.src.domains.humanresources.rules.employeevariablepay import (
    EmployeeVariablePayTransformer,
)

REF = "2026-12-10"


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .appName("test_employee_rules")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield session
    session.stop()


def by(df, key="employee_id"):
    return {r[key]: r.asDict() for r in df.collect()}


def test_org_join_keeps_unmatched_ids(spark):
    emp = spark.createDataFrame(
        [(1, 10, 100), (2, 99, 999)], "employee_id int, jobrole_id int, department_id int"
    )
    jobs = spark.createDataFrame(
        [(10, "analyst", Decimal("3000"), None)],
        "jobrole_id int, job_title string, min_salary decimal(19,4), max_salary decimal(19,4)",
    )
    depts = spark.createDataFrame(
        [(100, "finance", "admin")], "department_id int, department_name string, group_name string"
    )

    out = by(EmployeeOrgTransformer(jobs, depts).transform(emp))

    assert out[1]["job_title"] == "analyst" and out[1]["department_group"] == "admin"
    assert out[1]["job_min_salary"] == Decimal("3000")
    assert out[2]["job_title"] is None and out[2]["department_name"] is None
    assert len(out) == 2


def test_geography_flags_state_of_another_country(spark):
    emp = spark.createDataFrame(
        [(1, 1, 10), (2, 1, 20), (3, 1, 99)],
        "employee_id int, country_id int, state_province_id int",
    )
    countries = spark.createDataFrame(
        [(1, "brazil", "BR", "south america")],
        "country_id int, country_name string, country_code string, countryregion string",
    )
    states = spark.createDataFrame(
        [(10, "sao paulo", "SP", 1), (20, "texas", "TX", 2)],
        "state_province_id int, state_province_name string, state_province_code string, country_id int",
    )

    out = by(EmployeeGeographyTransformer(countries, states).transform(emp))

    assert out[1]["state_country_mismatch"] is False and out[1]["country_region"] == "south america"
    assert out[2]["state_country_mismatch"] is True
    assert out[3]["state_country_mismatch"] is None and out[3]["state_name"] is None
    assert "_state_country_id" not in out[1]


def test_compensation_band_and_compa_ratio(spark):
    rows = [
        (1, Decimal("5000"), Decimal("4000"), Decimal("6000")),
        (2, Decimal("3000"), Decimal("4000"), Decimal("6000")),
        (3, Decimal("7000"), Decimal("4000"), Decimal("6000")),
        (4, Decimal("9000"), Decimal("4000"), None),
        (5, None, Decimal("4000"), Decimal("6000")),
        (6, Decimal("5000"), None, None),
    ]
    df = spark.createDataFrame(
        rows,
        "employee_id int, current_salary decimal(19,4), job_min_salary decimal(19,4), job_max_salary decimal(19,4)",
    )

    out = by(EmployeeCompensationTransformer(salary_col="current_salary").transform(df))

    assert out[1]["salary_band_position"] == "within" and out[1]["compa_ratio"] == pytest.approx(
        1.0
    )
    assert out[1]["is_outside_band"] is False
    assert out[2]["salary_band_position"] == "below" and out[2]["is_outside_band"] is True
    assert out[3]["salary_band_position"] == "above"
    assert out[4]["salary_band_position"] == "within" and out[4]["compa_ratio"] is None
    assert out[5]["salary_band_position"] == "unknown" and out[5]["is_outside_band"] is None
    assert out[6]["salary_band_position"] == "unknown"


def test_currency_conversion_and_missing_rate(spark):
    df = spark.createDataFrame(
        [
            (1, "BRL", Decimal("1000")),
            (2, "usd", Decimal("100")),
            (3, "EUR", Decimal("100")),
            (4, None, Decimal("1")),
        ],
        "employee_id int, local_currency string, current_salary decimal(19,4)",
    )

    out = by(EmployeeCurrencyTransformer({"BRL": 1.0, "USD": 5.5}).transform(df))

    assert out[1]["salary_brl"] == pytest.approx(1000.0)
    assert out[2]["salary_brl"] == pytest.approx(550.0)
    assert out[3]["salary_brl"] is None and out[4]["salary_brl"] is None


def test_tenure_status_bands_and_attrition(spark):
    rows = [
        (1, date(2020, 12, 10), None),
        (2, date(2026, 6, 1), None),
        (3, date(2022, 1, 1), date(2022, 6, 1)),
        (4, date(2027, 1, 1), None),
        (5, date(2024, 1, 1), date(2023, 1, 1)),
        (6, None, None),
        (7, date(2022, 1, 1), date(2030, 1, 1)),
    ]
    df = spark.createDataFrame(rows, "employee_id int, hire_date date, enddate date")

    out = by(EmployeeTenureTransformer(reference_date=REF).transform(df))

    assert out[1]["employment_status"] == "active" and out[1]["tenure_band"] == "3y_plus"
    assert out[2]["tenure_band"] == "under_1y" and out[2]["is_terminated"] is False
    assert out[3]["employment_status"] == "terminated" and out[3]["tenure_days"] == 151
    assert out[3]["left_within_first_year"] is True
    assert out[4]["employment_status"] == "future_hire" and out[4]["tenure_days"] is None
    assert out[5]["employment_status"] == "unknown" and out[6]["employment_status"] == "unknown"
    assert out[7]["employment_status"] == "active" and out[7]["left_within_first_year"] is None


def test_age_band_placeholder_and_hired_under_age(spark):
    rows = [
        (1, date(1980, 1, 1), date(2020, 1, 1)),
        (2, date(2005, 5, 5), date(2021, 5, 5)),
        (3, date(2000, 1, 1), date(2022, 1, 1)),
        (4, None, date(2022, 1, 1)),
        (5, date(2040, 1, 1), date(2022, 1, 1)),
    ]
    df = spark.createDataFrame(rows, "employee_id int, birthdate date, hire_date date")

    out = by(EmployeeAgeTransformer(reference_date=REF).transform(df))

    assert out[1]["age_years"] == 46 and out[1]["age_band"] == "45_54"
    assert (
        out[1]["birthdate_is_placeholder"] is True and out[3]["birthdate_is_placeholder"] is False
    )
    assert out[2]["hired_under_age"] is False  # exactly 16 at hire
    assert out[3]["hired_under_age"] is False and out[3]["age_band"] == "25_34"
    assert out[4]["age_years"] is None and out[4]["hired_under_age"] is None
    assert out[5]["age_years"] is None


def test_variable_pay(spark):
    rows = [
        (1, Decimal("10000"), Decimal("10.00"), ["SP", "RJ"], None),
        (2, Decimal("8000"), None, None, None),
        (3, Decimal("5000"), None, None, Decimal("50000")),
    ]
    df = spark.createDataFrame(
        rows,
        "employee_id int, current_salary decimal(19,4), role_attributes_annual_bonus_target_pct decimal(19,4), role_attributes_managed_regions array<string>, role_attributes_approval_limit decimal(19,4)",
    )

    out = by(EmployeeVariablePayTransformer().transform(df))

    assert out[1]["has_variable_pay"] is True and out[1]["regions_count"] == 2
    assert out[1]["annual_salary"] == pytest.approx(120000.0)
    assert out[1]["target_bonus_value"] == pytest.approx(12000.0)
    assert out[1]["total_target_comp"] == pytest.approx(132000.0)
    assert out[2]["has_variable_pay"] is False and out[2]["target_bonus_value"] is None
    assert out[2]["total_target_comp"] == pytest.approx(96000.0) and out[2]["regions_count"] == 0
    assert out[3]["is_approver"] is True and out[2]["is_approver"] is False


def test_hierarchy_depth_reports_orphans_and_cycles(spark):
    rows = [
        (1, None),  # top
        (2, 1),
        (3, 2),
        (4, 3),
        (5, 77),  # manager not in the table
        (6, 6),  # own manager
        (7, 8),
        (8, 7),  # cycle
    ]
    df = spark.createDataFrame(rows, "employee_id int, manager_id int")

    out = by(EmployeeHierarchyTransformer(max_depth=6).transform(df))

    assert out[1]["hierarchy_depth"] == 0 and out[1]["has_manager"] is False
    assert (out[2]["hierarchy_depth"], out[3]["hierarchy_depth"], out[4]["hierarchy_depth"]) == (
        1,
        2,
        3,
    )
    assert out[1]["direct_reports"] == 1 and out[1]["is_manager"] is True
    assert out[4]["direct_reports"] == 0 and out[4]["is_manager"] is False
    assert out[5]["manager_missing"] is True and out[5]["hierarchy_unresolved"] is False
    assert out[6]["is_self_managed"] is True and out[6]["hierarchy_unresolved"] is True
    assert out[6]["direct_reports"] == 0 and out[6]["hierarchy_depth"] is None
    assert out[7]["hierarchy_unresolved"] is True and out[8]["hierarchy_unresolved"] is True
    assert len(out) == 8


def test_hierarchy_everyone_without_manager_is_depth_zero(spark):
    df = spark.createDataFrame([(1, None), (2, None)], "employee_id int, manager_id int")

    out = by(EmployeeHierarchyTransformer().transform(df))

    assert {o["hierarchy_depth"] for o in out.values()} == {0}
    assert not any(o["is_manager"] or o["manager_missing"] for o in out.values())


def test_quality_flags(spark):
    base = {
        "nationalidnumber": "529.982.247-25",
        "email": "ana.silva@empresa.com",
        "loginid": "ana.silva",
        "hire_date": date(2022, 1, 1),
        "enddate": None,
        "effective_enddate": None,
        "is_current": True,
        "current_salary": Decimal("5000"),
    }
    cases = {
        1: base,
        2: {**base, "nationalidnumber": "529.982.247-26"},
        3: {**base, "nationalidnumber": "11111111111"},
        4: {**base, "nationalidnumber": "123"},
        5: {**base, "email": "ana@empresa", "loginid": "other"},
        6: {**base, "enddate": date(2021, 1, 1)},
        7: {**base, "effective_enddate": date(2023, 1, 1)},
        8: {**base, "is_current": False},
        9: {**base, "current_salary": Decimal("0")},
        10: {**base, "nationalidnumber": None, "email": None, "loginid": None},
    }
    schema = "employee_id int, nationalidnumber string, email string, loginid string, hire_date date, enddate date, effective_enddate date, is_current boolean, current_salary decimal(19,4)"
    cols = [
        "nationalidnumber",
        "email",
        "loginid",
        "hire_date",
        "enddate",
        "effective_enddate",
        "is_current",
        "current_salary",
    ]
    df = spark.createDataFrame([(k, *[v[c] for c in cols]) for k, v in cases.items()], schema)

    out = by(EmployeeQualityTransformer().transform(df))

    assert (
        out[1]["cpf_valid"] is True
        and out[1]["has_dq_issue"] is False
        and out[1]["dq_issue_count"] == 0
    )
    assert out[2]["cpf_valid"] is False  # wrong check digit
    assert out[3]["cpf_valid"] is False  # all the same digit
    assert out[4]["cpf_valid"] is False
    assert out[5]["email_valid"] is False and out[5]["loginid_email_mismatch"] is True
    assert out[6]["enddate_before_hire"] is True
    assert out[7]["scd_inconsistent"] is True and out[8]["scd_inconsistent"] is True
    assert out[9]["salary_invalid"] is True
    assert out[10]["cpf_valid"] is False and out[10]["email_valid"] is False
    assert out[10]["loginid_email_mismatch"] is None and out[10]["dq_issue_count"] == 2
    assert "_cpf_digits" not in out[1]
