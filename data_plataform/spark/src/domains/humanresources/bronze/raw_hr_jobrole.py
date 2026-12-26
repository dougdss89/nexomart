from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType

from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_humanresources_jobrole(spark: SparkSession) -> dict:
    """Landing --> bronze.
    Copy row as-is from landing layer in parquet format
    to bronze layer, transforming in Delta table and
    adding metadata transformations.
    """

    reader = LoggingReader(
        ParquetLandingReader(
            schema_overrides={
                "min_salary": DecimalType(19, 4),
                "max_salary": DecimalType(19, 4),
            },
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
            LoggingTransformer(MetadataTransformer("humanresources_jobrole")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="humanresources",
            table="jobrole",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="humanresources",
        table="jobrole",
        partition_column="date_partition",
    )
