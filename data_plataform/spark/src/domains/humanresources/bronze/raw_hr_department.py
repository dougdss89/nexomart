from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType

from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CastTypesTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_humanresources_department(spark: SparkSession) -> dict:
    """Landing --> bronze.
    Copy row as-is from landing layer in parquet format
    to bronze layer, transforming in Delta table and
    adding metadata transformations.
    """

    reader = LoggingReader(ParquetLandingReader())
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
            LoggingTransformer(CastTypesTransformer({"manager_id": IntegerType()})),
            LoggingTransformer(AuditTransformer("bronze")),
            LoggingTransformer(MetadataTransformer("humanresources_department")),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="humanresources",
            table="department",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="humanresources",
        table="department",
        partition_column="date_partition",
    )
