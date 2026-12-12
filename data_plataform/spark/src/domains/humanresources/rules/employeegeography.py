import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer


class EmployeeGeographyTransformer(BaseTransformer):
    """Adds country and state attributes, and state_country_mismatch:
    State of the employee belongs to a different country than the employee country_id
    (null when the state is unknown)
    """

    def __init__(
        self,
        countries: DataFrame,
        states: DataFrame,
    ):
        self._countries = countries
        self._states = states

    def transform(self, df: DataFrame) -> DataFrame:
        countries = F.broadcast(
            self._countries.select(
                "country_id",
                "country_name",
                "country_code",
                F.col("countryregion").alias("country_region"),
            )
        )

        states = F.broadcast(
            self._states.select(
                "state_province_id",
                F.col("state_province_name").alias("state_name"),
                F.col("state_province_code").alias("state_code"),
                F.col("country_id").alias("_state_country_id"),
            )
        )

        out = df.join(
            countries,
            on="country_id",
            how="left",
        ).join(
            states,
            on="state_province_id",
            how="left",
        )

        return out.withColumn(
            "state_country_mismatch",
            F.when(
                F.col("_state_country_id").isNotNull() & F.col("country_id").isNotNull(),
                F.col("_state_country_id") != F.col("country_id"),
            ),
        ).drop("_state_country_id")
