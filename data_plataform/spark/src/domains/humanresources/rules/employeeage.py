import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import reference_day


class EmployeeAgeTransformer(BaseTransformer):
    """Age, age band and birthdate sanity.

    birthdate_is_placeholder: the birthdate equals the default the seeder writes for everyone,
    so the age says nothing. hired_under_age: the employee was younger than min_hire_age at hire."""

    def __init__(
        self,
        reference_date: str | None = None,
        min_hire_age: int = 16,
        placeholder_birthdate: str = "1980-01-01",
        birth_col: str = "birthdate",
        hire_col: str = "hire_date",
    ):
        self._reference_date = reference_date
        self._min_hire_age = min_hire_age
        self._placeholder = placeholder_birthdate
        self._birth = birth_col
        self._hire = hire_col

    def transform(self, df: DataFrame) -> DataFrame:
        today = reference_day(self._reference_date)
        birth = F.col(self._birth).cast("date")
        hire = F.col(self._hire).cast("date")

        age = F.when(
            birth.isNotNull() & (birth <= today), F.floor(F.months_between(today, birth) / 12)
        )

        band = (
            F.when(age.isNull(), None)
            .when(age < 25, "under_25")
            .when(age < 35, "25_34")
            .when(age < 45, "35_44")
            .when(age < 55, "45_54")
            .otherwise("55_plus")
        )

        age_at_hire = F.floor(F.months_between(hire, birth) / 12)

        return df.withColumns(
            {
                "age_years": age,
                "age_band": band,
                "birthdate_is_placeholder": F.when(
                    birth.isNotNull(), birth == F.lit(self._placeholder).cast("date")
                ),
                "hired_under_age": F.when(
                    birth.isNotNull() & hire.isNotNull(), age_at_hire < self._min_hire_age
                ),
            }
        )
