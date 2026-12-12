import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer


class EmployeeHierarchyTransformer(BaseTransformer):
    """Reporting chain of each employee. Needs the whole employee table in the DataFrame.

    direct_reports / is_manager: how many employees point at this one (self-management ignored).
    has_manager, is_self_managed, manager_missing: manager_id absent, equal to employee_id, or
    pointing at an id that is not in the table.
    hierarchy_depth: hops up to the top (0 = no manager). The chain is followed for at most
    max_depth hops; a cycle or a chain deeper than that gives hierarchy_unresolved = true and a
    null depth."""

    def __init__(
        self, max_depth: int = 8, id_col: str = "employee_id", manager_col: str = "manager_id"
    ):
        self._max_depth = max_depth
        self._id = id_col
        self._manager = manager_col

    def transform(self, df: DataFrame) -> DataFrame:
        emp, mgr = F.col(self._id), F.col(self._manager)

        reports = (
            df.where(mgr.isNotNull() & (mgr != emp))
            .groupBy(mgr.alias("_report_mgr"))
            .agg(F.count("*").alias("direct_reports"))
        )

        parents = df.select(emp.alias("_pid"), mgr.alias("_next"))

        chain = df.select(
            emp.alias("_id"),
            mgr.alias("_cur"),
            F.when(mgr.isNotNull(), 1).otherwise(0).alias("_depth"),
        )
        for _ in range(self._max_depth - 1):
            chain = chain.join(parents, chain["_cur"] == parents["_pid"], "left").select(
                "_id",
                F.when(F.col("_cur").isNotNull(), F.col("_next")).alias("_cur"),
                F.when(F.col("_cur").isNotNull() & F.col("_next").isNotNull(), F.col("_depth") + 1)
                .otherwise(F.col("_depth"))
                .alias("_depth"),
            )

        resolved = chain.select(
            "_id",
            F.when(F.col("_cur").isNull(), F.col("_depth")).alias("hierarchy_depth"),
            F.col("_cur").isNotNull().alias("hierarchy_unresolved"),
        )

        existing = df.select(emp.alias("_exists_id"))

        out = (
            df.join(reports, emp == F.col("_report_mgr"), "left")
            .join(resolved, emp == F.col("_id"), "left")
            .join(existing, mgr == F.col("_exists_id"), "left")
        )

        return out.withColumns(
            {
                "direct_reports": F.coalesce(F.col("direct_reports"), F.lit(0)),
                "is_manager": F.coalesce(F.col("direct_reports"), F.lit(0)) > 0,
                "has_manager": mgr.isNotNull(),
                "is_self_managed": mgr == emp,
                "manager_missing": mgr.isNotNull() & F.col("_exists_id").isNull(),
            }
        ).drop("_report_mgr", "_id", "_exists_id")
