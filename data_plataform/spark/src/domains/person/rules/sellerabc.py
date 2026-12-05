import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window

from spark.src.common.transformer import BaseTransformer
from spark.src.domains.person.rules._cast import as_double


class SellerAbcTransformer(BaseTransformer):
    """ABC class by cumulative share of gross revenue (Pareto).

    A: sellers that make up the first a_share of the revenue (default 80%), 
    B: up to b_share (95%), 
    C: the rest. 
    revenue_rank is 1 for the biggest seller. 
    Sellers with missing or negative revenue get null. 
    partition_by ranks inside groups (e.g. information_sellertype);the default is one ranking for the whole table. 
    A window with no partition runs on a single task, fine for this table size."""
    
    def __init__(self,
                 revenue_col:str = "metrics_total_gross_revenue",
                 id_col: str = "seller_id",
                 a_share: float = 0.80,
                 b_share: float = 0.95,
                 partition_by: list[str] | None = None,
    ):
        self._revenue = revenue_col
        self._id = id_col
        self._a = a_share
        self._b = b_share
        self._partition = partition_by or []
        
    def transform(self, df: DataFrame) -> DataFrame:
        
        revenue = as_double(self._revenue)
        df = df.withColumn("_rev", F.when(revenue >= 0, revenue))
        
        group = Window.partitionBy(*self._partition)
        ordered = group.orderBy(F.col("_rev").desc_nulls_last(), F.col(self._id).asc())
        
        before = F.coalesce(
            F.sum("_rev").over(ordered.rowsBetween(Window.unboundedPreceding, -1)), F.lit(0.)
        )
        
        total = F.sum("_rev").over(group)
        share_before = before / total
        
        abc = (
            F.when(F.col("_rev").isNull() | (total <= 0), F.lit(None).cast("string"))
            .when(share_before < self._a, "A")
            .when(share_before < self._b, "B")
            .otherwise("C")
        )
        
        return df.withColumns(
            {
                "abc_class": abc,
                "revenue_rank": F.when(F.col("_rev").isNotNull(), F.row_number().over(ordered))
            }
        ).drop("_rev")