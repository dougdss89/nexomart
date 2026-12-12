import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_double


class EmployeeVariablePayTransformer(BaseTransformer):
    """Variable pay from the role_attributes columns.

    annual_salary = current_salary * salary_periods_per_year (12 when current_salary is monthly,
    1 when it is already annual). target_bonus_value = annual_salary * bonus pct / 100, only for
    employees that have a bonus target. total_target_comp = annual_salary + bonus (0 without one).
    regions_count: size of managed_regions (0 when absent). is_approver: has a purchasing limit."""

    def __init__(
        self,
        salary_periods_per_year: int = 12,
        salary_col: str = "current_salary",
        pct_col: str = "role_attributes_annual_bonus_target_pct",
        regions_col: str = "role_attributes_managed_regions",
        limit_col: str = "role_attributes_approval_limit",
    ):
        self._periods = salary_periods_per_year
        self._salary = salary_col
        self._pct = pct_col
        self._regions = regions_col
        self._limit = limit_col

    def transform(self, df: DataFrame) -> DataFrame:
        pct, limit = as_double(self._pct), as_double(self._limit)
        annual = as_double(self._salary) * self._periods
        has_bonus = F.coalesce(pct > 0, F.lit(False))
        bonus = F.when(has_bonus, annual * pct / 100)

        return df.withColumns(
            {
                "has_variable_pay": has_bonus,
                "regions_count": F.when(
                    F.col(self._regions).isNotNull(), F.size(self._regions)
                ).otherwise(0),
                "annual_salary": F.round(annual, 2),
                "target_bonus_value": F.round(bonus, 2),
                "total_target_comp": F.round(annual + F.coalesce(bonus, F.lit(0.0)), 2),
                "is_approver": F.coalesce(limit > 0, F.lit(False)),
            }
        )
