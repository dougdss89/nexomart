import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import BooleanType, IntegerType

from spark.src.common.column_validator import ColumnValidator
from spark.src.common.transformer import BaseTransformer


class NormalizeToBoolean(BaseTransformer):
    """Normalize columns to float type"""

    def __init__(
        self, columns: list[str], validator: ColumnValidator = ColumnValidator(IntegerType)
    ):
        self._columns = columns
        self._validator = validator

    def transform(self, df: DataFrame) -> DataFrame:
        """Normalize column to bool type"""

        valid_columns = self._validator.validate(df, self._columns)

        if not valid_columns:
            return df

        df = df.withColumns(
            {col_name: F.col(col_name).cast(BooleanType()) for col_name in valid_columns}
        )

        return df
