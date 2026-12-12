from itertools import chain

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_double


class EmployeeCurrencyTransformer(BaseTransformer):
    """Salary converted to one base currency:
    salary_<base> = salary * rates[local_currency]
    """

    def __init__(
        self,
        rates: dict[str, float],
        base_currency: str = "BRL",
        currency_col: str = "local_currency",
        salary_col: str = "current_salary",
    ):
        self._rates = {code.upper(): rate for code, rate in rates.items()}
        self._base = base_currency.upper()
        self._currency = currency_col
        self._salary = salary_col

    def transform(self, df: DataFrame) -> DataFrame:
        rate_map = F.create_map(*[F.lit(rate_mp) for rate_mp in chain(*self._rates.items())])
        rate = rate_map[F.upper(F.trim(F.col(self._currency)))]

        return df.withColumn(
            f"salary_{self._base.lower()}", F.round(as_double(self._salary) * rate, 2)
        )
