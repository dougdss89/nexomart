import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_double


class EmployeeCompensationTransformer(BaseTransformer):
    """Salary against the pay band of the job role. Bands are in BRL, so the salary
    must be in BRL too: run EmployeeCurrencyTransformer first and compare salary_brl,
    never the local salary.

    compa_ratio: salary / band midpoint (1.0 = paid at the midpoint); null without a closed band.
    salary_band_position: below the minimum, above the maximum, within, or unknown (no salary or
    no minimum). The maximum is optional: without it nobody is above the band.
    """

    def __init__(
        self,
        salary_col: str = "salary_brl",
        min_col: str = "job_min_salary",
        max_col: str = "job_max_salary",
    ):
        self._salary = salary_col
        self._min = min_col
        self._max = max_col

    def transform(self, df: DataFrame) -> DataFrame:
        salary, low, high = as_double(self._salary), as_double(self._min), as_double(self._max)

        mid = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2)

        position = (
            F.when(salary.isNull() | low.isNull(), "unknown")
            .when(salary < low, "below")
            .when(high.isNotNull() & (salary > high), "above")
            .otherwise("within")
        )

        df = df.withColumns(
            {
                "job_mid_salary": F.round(mid, 2),
                "compa_ratio": F.round(F.when(mid > 0, salary / mid), 4),
                "salary_band_position": position,
            }
        )

        return df.withColumn(
            "is_outside_band",
            F.when(
                F.col("salary_band_position") != "unknown",
                F.col("salary_band_position").isin("below", "above"),
            ),
        )
