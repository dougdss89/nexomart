import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_double

class SellerRiskTransformer(BaseTransformer):
    
    """ Risk of the seller from chargeback rate and average rating
        high:    chargeback >= chargeback_high AND rating <= rating_low (the 'toxic partner')
        medium:  only one of the two
        low:     neither
        unknown: either metric missing.
        is_toxic_active flags a high-risk seller that is still active, the one to act on."""
        
    def __init__(
        self,
        chargeback_high: float = 0.10,
        rating_low: float = 2.5,
        chargeback_col: str = "metrics_chargeback_rate",
        rating_col: str = "metrics_average_rating",
        active_col: str = "is_active",
    ):
        
        self._chargeback_high = chargeback_high
        self._rating_low = rating_low
        self._chargeback = chargeback_col
        self._rating = rating_col
        self._active = active_col
        
    def transform(self, df: DataFrame) -> DataFrame:
        chargeback, rating = as_double(self._chargeback), as_double(self._rating)
        bad_chargeback = chargeback >= self._chargeback_high
        bad_rating = rating <= self._rating_low
        
        tier = (
            F.when(chargeback.isNull() | rating.isNull(), "unknown")
            .when(bad_chargeback & bad_rating, "high")
            .when(bad_chargeback | bad_rating, "medium")
            .otherwise("low")
        )
        
        df = df.withColumn("risk_tier", tier)
        
        return df.withColumns(
            {
                "is_toxic_partner": F.col("risk_tier") == "high",
                "is_toxic_active": (F.col("risk_tier") == "high")
                & F.coalesce(F.col(self._active), F.lit(False)),
            }
        )
        
        