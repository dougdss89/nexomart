from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, LongType

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_marketing_marketingcampaign(spark: SparkSession) -> dict:
    """Landing --> bronze.
    Copy row as-is from landing layer in parquet format
    to bronze layer, transforming in Delta table and
    adding metadata transformations.
    """

    reader = IncrementalReader(
        LoggingReader(
            ParquetLandingReader(
                schema_overrides={
                    "total_budget": DecimalType(19, 4),
                    "end_date": LongType(),
                }
            )
        )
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
            LoggingTransformer(AuditTransformer("bronze")),
            LoggingTransformer(MetadataTransformer("marketing_marketingcampaign")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="marketing",
            table="marketingcampaign",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="marketing",
        table="marketingcampaign",
        partition_column="date_partition",
    )
