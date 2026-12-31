from pyspark.sql.session import SparkSession
from pyspark.sql.types import LongType

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_product_category_raw(spark: SparkSession) -> dict:
    """Landing -> Bronze for product.product_category.

    Copies rows as-is (no source value is changed) and only adds lineage columns:
    _ingested_at/_source_layer (Audit) and __metadata__/date_partition (Metadata).
    
    The first run (no Bronze table yet) loads everything; later runs only load rows newer
    than what Bronze already holds. Append-only, partitioned by date_partition.

    Returns the writer result: {"status": ..., "table": ...}.
    """
    # Every landing file so far has only NULLs here, so the older ones carry no real type.
    reader = IncrementalReader(
        LoggingReader(ParquetLandingReader(schema_overrides={"parent_category_id": LongType()}))
    )

    writer = LoggingWriter(
        DeltaTableWriter(
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
            }
        )
    )

    metadata = CompositeTransformer(
        [
            LoggingTransformer(AuditTransformer(layer="bronze")),
            LoggingTransformer(MetadataTransformer(dataset="product_productcategory")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="product",
            table="productcategory",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="product",
        table="productcategory",
        partition_column="date_partition",
    )
