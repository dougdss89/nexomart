import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from spark.src.common.column_validator import ColumnValidator
from spark.src.common.transformer import BaseTransformer


class NestTransformer(BaseTransformer):
    """Wraps a struct column inside a one-field struct of the same name, so a later
    FlattenTransformer([wrapper]) names its fields <column>_<field> instead of the bare <field>.
    Use it after ExplodeTransformer, where the element becomes a root struct whose fields would
    otherwise lose the column name as a prefix."""

    def __init__(
        self,
        column: str,
        wrapper: str | None = None,
        validator: ColumnValidator = ColumnValidator(StructType),
    ):
        self._column = column
        self._wrapper = wrapper or f"{column}_nested"
        self._validator = validator

    def transform(self, df: DataFrame) -> DataFrame:
        if not self._validator.validate(df, [self._column]):
            return df

        return df.withColumn(self._wrapper, F.struct(F.col(self._column).alias(self._column))).drop(
            self._column
        )
