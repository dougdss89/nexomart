from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_product_embedding_raw(spark: SparkSession) -> dict:
    """Landing -> Bronze for product.product_embedding.

    Copies rows as-is (no source value is changed) and only adds lineage columns:
    _ingested_at/_source_layer (Audit) and __metadata__/date_partition (Metadata).
    The first run (no Bronze table yet) loads everything; later runs only load rows newer
    than what Bronze already holds. Append-only, partitioned by date_partition.

    Returns the writer result: {"status": ..., "table": ...}.
    """
    reader = IncrementalReader(LoggingReader(ParquetLandingReader()))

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
            LoggingTransformer(MetadataTransformer(dataset="product_productembedding")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="product",
            table="productembedding",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="product",
        table="productembedding",
        partition_column="date_partition",
    )
