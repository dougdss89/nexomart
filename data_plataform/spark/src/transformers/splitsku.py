import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType

from spark.src.common.column_validator import ColumnValidator
from spark.src.common.transformer import BaseTransformer

# "LEV-MENS-PRE-60638": prefix (brand-model-color), then the numeric id after the last hyphen.
SKU_PATTERN = r"^(.*)-(\d+)$"


class SplitSkuTransformer(BaseTransformer):
    """Splits a SKU at its last hyphen into sku_name ("LEV-MENS-PRE") and sku_id ("60638").
    A SKU without a trailing numeric id (null, "Not Available", chaos) keeps the whole text in
    sku_name and gets a null sku_id. sku_id stays a string to keep leading zeros ("00412").
    The original column is untouched."""

    def __init__(
        self,
        column: str = "sku",
        name_column: str = "sku_name",
        id_column: str = "sku_id",
        validator: ColumnValidator = ColumnValidator(StringType),
    ):
        self._column = column
        self._name_column = name_column
        self._id_column = id_column
        self._validator = validator

    def transform(self, df: DataFrame) -> DataFrame:
        if not self._validator.validate(df, [self._column]):
            return df

        text = F.trim(F.col(self._column))
        has_id = text.rlike(SKU_PATTERN)

        return df.withColumn(
            self._name_column,
            F.when(has_id, F.regexp_extract(text, SKU_PATTERN, 1)).otherwise(text),
        ).withColumn(self._id_column, F.when(has_id, F.regexp_extract(text, SKU_PATTERN, 2)))
