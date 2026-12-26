from pyspark.sql import SparkSession
from pyspark.sql.types import DecimalType, LongType

from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_humanresources_employee(spark: SparkSession) -> dict:
    """Landing --> bronze.
    Copy row as-is from landing layer in parquet format
    to bronze layer, transforming in Delta table and
    adding metadata transformations.
    """

    reader = LoggingReader(
        ParquetLandingReader(
            schema_overrides={
                "manager_id": LongType(),
                "state_province_id": LongType(),
                "enddate": LongType(),
                "current_salary": DecimalType(19, 4),
                "effective_enddate": LongType(),
            }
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
            LoggingTransformer(MetadataTransformer("humanresources_employee")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="humanresources",
            table="employee",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="humanresources",
        table="employee",
        partition_column="date_partition",
    )
