from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.domains.product.schema.schema import PRODUCT_DETAILS_DDL
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.extractsize import ExtractSizeTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.splitname import SplitNameTransformer
from spark.src.transformers.splitsku import SplitSkuTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.totimestamp import NormalizeToTimestamp
from spark.src.transformers.unknownjsonkeys import UnknownJsonKeysTransformer


def ingestion_product_product_silver(spark: SparkSession) -> dict:
    
    """Ingestion product data from raw to silver layer applying data transformations"""
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer="bronze"), layer="silver"))

    validator = NoduplicateMergeKeysValidator()

    writer = LoggingWriter(
        DeltaMergeHistory(
            merge_keys=["product_id"],
            validator=validator,
            track_columns=[
                "product_name",
                "model_id",
                "category_id",
                "list_price",
                "price",
                "tax",
            ],
            cluster_by=[
                "product_id",
                "model_id",
                "category_id",
            ],
            schema_evolution=True,
            effective_column="updated_at",
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
            },
        )
    )

    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["product_id"])),
            LoggingTransformer(
                ParseJsonTransformer(
                    ["productdetails"], schemas={"productdetails": PRODUCT_DETAILS_DDL}
                )
            ),
            LoggingTransformer(
                UnknownJsonKeysTransformer("productdetails_raw", PRODUCT_DETAILS_DDL)
            ),
            LoggingTransformer(FlattenTransformer(["productdetails"])),
            LoggingTransformer(
                NormalizeToTimestamp(
                    [
                        "sell_start_date",
                        "sell_end_date",
                        "created_at",
                        "updated_at",
                    ]
                )
            ),
            LoggingTransformer(
                NormalizeToDecimal(
                    [
                        "tax",
                        "list_price",
                        "price",
                    ]
                )
            ),
            LoggingTransformer(
                SplitNameTransformer("product_name", output_column=["product_name"])
            ),
            LoggingTransformer(SplitSkuTransformer("sku")),
            LoggingTransformer(ExtractSizeTransformer("size")),
            LoggingTransformer(
                CleanStringsTransformer(
                    [
                        "sku",
                        "brand",
                        "size",
                        "color",
                        "voltage",
                        "material",
                    ]
                )
            ),
            LoggingTransformer(
                FillNullValues(
                    [
                        "sku",
                        "brand",
                        "size",
                        "color",
                        "voltage",
                        "material",
                    ]
                )
            ),
            LoggingTransformer(AuditTransformer(layer="silver")),
        ]
    )

    df = transform.transform(
        reader.read(
            spark,
            schema="product",
            table="product",
        )
    )

    return writer.write(
        spark,
        df,
        layer="silver",
        schema="product",
        table="product",
    )
