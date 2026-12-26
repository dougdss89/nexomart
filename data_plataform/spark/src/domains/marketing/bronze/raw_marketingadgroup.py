from pyspark.sql import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_marketing_marketingadgroup(spark: SparkSession) -> dict:
    """Landing --> bronze.
    Copy row as-is from landing layer in parquet format
    to bronze layer, transforming in Delta table and
    adding metadata transformations.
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
            LoggingTransformer(AuditTransformer("bronze")),
            LoggingTransformer(MetadataTransformer("marketing_marketingadgroup")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="marketing",
            table="marketingadgroup",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="marketing",
        table="marketingadgroup",
        partition_column="date_partition",
    )
