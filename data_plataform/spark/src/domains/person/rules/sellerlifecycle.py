import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_date, reference_day


class SellerLifecycleTransformer(BaseTransformer):
    """Where the seller is in the relationship.

    new:     opened within new_days
    active:  last sale within lapsing_days
    lapsing: last sale between lapsing_days and churn_days ago
    churned: last sale more than churn_days ago
    unknown: missing or inconsistent dates.
    The last sale is the declared metrics_date_last_sale; real recency needs the sales orders."""

    def __init__(
        self,
        reference_date: str | None = None,
        new_days: int = 90,
        lapsing_days: int = 90,
        churn_days: int = 365,
        opened_col: str = "opened_date",
        last_col: str = "metrics_date_last_sale",
    ):
        self._reference_date = reference_date
        self._new = new_days
        self._lapsing = lapsing_days
        self._churn = churn_days
        self._opened = opened_col
        self._last = last_col

    def transform(self, df: DataFrame) -> DataFrame:
        today = reference_day(self._reference_date)
        opened = F.col(self._opened).cast("date")
        last = as_date(self._last)
        tenure = F.date_diff(today, opened)
        since_last = F.date_diff(today, last)

        stage = (
            F.when(
                opened.isNull()
                | last.isNull()
                | (tenure < 0)
                | (since_last < 0)
                | (F.date_diff(last, opened) < 0),
                "unknown",
            )
            .when(tenure <= self._new, "new")
            .when(since_last > self._churn, "churned")
            .when(since_last > self._lapsing, "lapsing")
            .otherwise("active")
        )

        return df.withColumns(
            {"tenure_days": tenure, "days_since_last_sale": since_last, "lifecycle_stage": stage}
        )
