from pyspark.sql.session import SparkSession
from pyspark.sql.types import DecimalType

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer


def ingestion_transaction_type_raw(spark: SparkSession) -> dict:
    """Extracting data from Warehouse schema on landing layer
    to raw layer applying some metadata transformations
    """

    reader = IncrementalReader(LoggingReader(ParquetLandingReader(schema_overrides=
                                                                  {
                                                                      "costrate": DecimalType(19,4),
                                                                      "availability": DecimalType(19,4)
                                                                  })))

    writer = LoggingWriter(
        DeltaTableWriter(
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
            }
        ),
    )

    metadata = CompositeTransformer(
        [
            LoggingTransformer(AuditTransformer(layer="bronze")),
            LoggingTransformer(
                MetadataTransformer(
                    dataset="warehouse_transactiontype",
                )
            ),
        ]
    )

    df = metadata.transform(
        reader.read(
            spark,
            schema="warehouse",
            table="transactiontype",
        )
    )

    return writer.write(
        spark,
        df,
        layer="bronze",
        schema="warehouse",
        table="transactiontype",
        partition_column="date_partition",
    )
