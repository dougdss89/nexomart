import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import reference_day


class EmployeeTenureTransformer(BaseTransformer):
    """Employment status and time at the company.

    employment_status: future_hire (hired after the reference date), terminated (enddate on or
    before the reference date), active, or unknown (no hire date, or enddate before the hire).
    Tenure counts up to the end date for terminated employees and up to the reference date
    otherwise. left_within_first_year marks early attrition."""

    def __init__(
        self,
        reference_date: str | None = None,
        hire_col: str = "hire_date",
        end_col: str = "enddate",
    ):
        self._reference_date = reference_date
        self._hire = hire_col
        self._end = end_col

    def transform(self, df: DataFrame) -> DataFrame:
        today = reference_day(self._reference_date)
        hire = F.col(self._hire).cast("date")
        end = F.col(self._end).cast("date")

        status = (
            F.when(hire.isNull() | (end.isNotNull() & (end < hire)), "unknown")
            .when(hire > today, "future_hire")
            .when(end.isNotNull() & (end <= today), "terminated")
            .otherwise("active")
        )

        df = df.withColumn("employment_status", status)

        counted = F.col("employment_status").isin("active", "terminated")
        tenure_days = F.when(counted, F.date_diff(F.least(F.coalesce(end, today), today), hire))
        tenure_years = F.round(tenure_days / 365.25, 2)

        band = (
            F.when(tenure_days.isNull(), None)
            .when(tenure_days < 365, "under_1y")
            .when(tenure_days < 3 * 365, "1_3y")
            .otherwise("3y_plus")
        )

        return df.withColumns(
            {
                "tenure_days": tenure_days,
                "tenure_years": tenure_years,
                "tenure_band": band,
                "is_terminated": F.col("employment_status") == "terminated",
                "left_within_first_year": F.when(
                    F.col("employment_status") == "terminated", tenure_days < 365
                ),
            }
        )
