from pyspark.sql import SparkSession

from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.transformer import CompositeTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.domains.humanresources.rules.employeeage import EmployeeAgeTransformer
from spark.src.domains.humanresources.rules.employeecompensation import (
    EmployeeCompensationTransformer,
)
from spark.src.domains.humanresources.rules.employeecurrency import EmployeeCurrencyTransformer
from spark.src.domains.humanresources.rules.employeegeography import EmployeeGeographyTransformer
from spark.src.domains.humanresources.rules.employeehierarchy import EmployeeHierarchyTransformer
from spark.src.domains.humanresources.rules.employeeorg import EmployeeOrgTransformer
from spark.src.domains.humanresources.rules.employeequality import EmployeeQualityTransformer
from spark.src.domains.humanresources.rules.employeetenure import EmployeeTenureTransformer
from spark.src.domains.humanresources.rules.employeevariablepay import (
    EmployeeVariablePayTransformer,
)
from spark.src.domains.humanresources.silver.rates import BRL_PER_UNIT


def ingestion_hremployee_gold(spark: SparkSession, reference_date: str | None = None) -> dict:
    """ Silver --> Gold for humanresources_employee recomputed in full on every run
        referece_date (YYYY-MM-DD) pins the recently calculation; default is today.
    """
    reader = LoggingReader(DeltaTableReader(layer="silver"))
    writer = LoggingWriter(
        DeltaTableWriter(
            mode="overwrite",
            partition_column="department_id",
            options={"optimizeWrite": "true"},
        )
    )

    jobroles = reader.read(spark, schema="humanresources", table="jobrole")
    departments = reader.read(spark, schema="humanresources", table="department")
    countries = reader.read(spark, schema="person", table="countryregion")
    states = reader.read(spark, schema="person", table="stateprovince")

    transform = CompositeTransformer(
        [
            EmployeeOrgTransformer(
                jobroles, departments
            ),  # 1. adds job_min_salary / job_max_salary
            EmployeeCurrencyTransformer(BRL_PER_UNIT),  # 2. adds salary_brl
            EmployeeCompensationTransformer(),  # 3. needs 1 and 2
            EmployeeGeographyTransformer(countries, states),
            EmployeeTenureTransformer(reference_date),
            EmployeeAgeTransformer(reference_date),
            EmployeeVariablePayTransformer(),
            EmployeeHierarchyTransformer(),
            EmployeeQualityTransformer(),
        ]
    )

    df = transform.transform(
        reader.read(
            spark,
            schema="humanresources",
            table="employee",
        )
    )

    return writer.write(
        spark,
        df,
        layer="gold",
        schema="humanresources",
        table="employee_profile",
    )
