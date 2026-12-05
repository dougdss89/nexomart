import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_date, as_double

class SellerValueTransformer(BaseTransformer):
    
    """ Value of the seller for the marketplace

        avg_order_value: gross revenue / orders.
        items_per_order: items sold / orders.
        annual_revenue: revenue spread over the span between first and last sale (at least one year,
        so a one-week seller is not annualised into a huge number).
        platform_revenue: gross revenue * commission_rate, what the platform earns from the seller.
        Zero orders, negative revenue or an inverted date span give null."""
    
    def __init__(
        self,
        orders_col: str = "metrics_count_orders",
        items_col: str = "metrics_total_items_sold",
        revenue_col: str = "metrics_total_gross_revenue",
        first_col: str = "metrics_date_first_sale",
        last_col:str = "metrics_date_last_sale",
        commission_col: str = "commission_rate",
    ):
        self._orders = orders_col
        self._items = items_col
        self._revenue = revenue_col
        self._first = first_col
        self._last = last_col
        self._commission = commission_col
        
    def transform(self, df: DataFrame) -> DataFrame:
        
        orders = as_double(self._orders)
        items = as_double(self._items)
        revenue = as_double(self._revenue)
        commission= as_double(self._commission)
        span_days = F.date_diff(as_date(self._last), as_date(self._first))
        
        valid = (orders > 0) & (revenue >= 0) & (span_days >= 0)
        years = F.greatest(span_days / 365.0, F.lit(1.0))
        
        return df.withColumns(
            {
                "avg_order_value":  F.when(valid, F.round(revenue / orders, 4)),
                "items_per_order":  F.when((orders > 0) & (items >= 0), F.round(items / orders, 4)),
                "annual_revenue":   F.when(valid, F.round(revenue / years, 4)),
                "platform_revenue": F.when(
                    (revenue >= 0) & (commission >= 0), F.round(revenue * commission, 4)
                )
            }
        )
        