import pyspark.sql.functions as F
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.types import StringType

from spark.src.common.column_validator import ColumnValidator
from spark.src.common.transformer import BaseTransformer


class UnknownJsonKeysTransformer(BaseTransformer):
    """
    Lists the top level JSON keys of a raw text column that are missing from a fixed DDL.
    ParseJsonTransformer with a fixed schema silently drops any key the DDL does not declare
    Run this on the raw copy <column>_raw, kept by keep_raw=true to see what was dropped.

    Adds <column>_unknown_keys: an empty array when every key is known, null when the text is
    not valid JSON.
    Only top level keys are checked, not the ones inside nested structs.

    With fail_on_unknown= True the transform runs one small Spark job and raises, listing up to
    20 distinct unknown keys. Leave it false to only record them in the column
    """

    def __init__(
        self,
        column: str,
        expected_ddl: str,
        output_column: str | None = None,
        fail_on_unknown: bool = False,
        validator: ColumnValidator = ColumnValidator(StringType),
    ):
        self._column = column
        self._expected_ddl = expected_ddl
        self._output = output_column or f"{column}_unknown_keys"
        self._fail_on_unknown = fail_on_unknown
        self._validator = validator

    def transform(self, df: DataFrame) -> DataFrame:
        if not self._validator.validate(df, [self._column]):
            return df

        expected = df.sparkSession.createDataFrame([], self._expected_ddl).columns

        keys = F.expr(f"json_object_keys(`{self._column}`)")
        df = df.withColumn(
            self._output, F.array_except(keys, F.array(*[F.lit(k) for k in expected]))
        )

        if self._fail_on_unknown:
            unknown = (
                df.filter(F.size(self._output) > 0)
                .select(F.explode(self._output).alias("key"))
                .distinct()
                .limit(20)
                .collect()
            )

            if unknown:
                names = sorted(row["key"] for row in unknown)
                raise ValueError(f"{self._column} has keys outside the DDL: {names}")

        return df
