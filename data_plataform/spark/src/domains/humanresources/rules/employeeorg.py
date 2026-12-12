import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from spark.src.common.transformer import BaseTransformer


class EmployeeOrgTransformer(BaseTransformer):
    """Adds the job role and the department by id.
    Left joins: an employee whose jobrole_id or department_id has no match is kept
    with nulls
    """

    def __init__(
        self,
        jobroles: DataFrame,
        departments: DataFrame,
    ):
        self._jobroles = jobroles
        self._departments = departments

    def transform(self, df: DataFrame) -> DataFrame:
        jobs = F.broadcast(
            self._jobroles.select(
                "jobrole_id",
                "job_title",
                F.col("min_salary").alias("job_min_salary"),
                F.col("max_salary").alias("job_max_salary"),
            )
        )

        depts = F.broadcast(
            self._departments.select(
                "department_id",
                "department_name",
                F.col("group_name").alias("department_group"),
            )
        )

        return df.join(jobs, on="jobrole_id", how="left").join(
            depts, on="department_id", how="left"
        )
