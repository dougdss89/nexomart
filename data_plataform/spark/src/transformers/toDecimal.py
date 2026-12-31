import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import DecimalType, DoubleType, FloatType, StringType

from spark.src.common.column_validator import ColumnValidator
from spark.src.common.transformer import BaseTransformer


class NormalizeToDecimal(BaseTransformer):
    """Casts string, float and double columns to DECIMAL(19,4). Other types are left untouched."""

    def __init__(
        self,
        columns: list[str],
        validator: ColumnValidator = ColumnValidator((StringType, FloatType, DoubleType)),
    ):
        self._columns = columns
        self._validator = validator

    def transform(self, df: DataFrame) -> DataFrame:
        """Normalize columns to decimal type"""

        valid_columns = self._validator.validate(df, self._columns)

        if not valid_columns:
            return df

        df = df.withColumns(
            {col_name: F.col(col_name).cast(DecimalType(19, 4)) for col_name in valid_columns}
        )

        return df
