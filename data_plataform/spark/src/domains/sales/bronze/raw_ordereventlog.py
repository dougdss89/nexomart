from pyspark.sql.session import SparkSession
from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer

def ingestion_ordereventlog_raw(spark: SparkSession) -> dict:
    
    """ Ingestion data from landing layer to raw layer 
        adding metadata columns.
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
            AuditTransformer(layer="bronze"),
            MetadataTransformer(dataset= "sales_orderventlog"),
        ]
    )
    
    df = metadata.transform(reader.read(spark, 
                                        schema= "bronze", 
                                        table= "ordereventlog",))
    
    return writer.write(spark,
                        df,
                        layer = "bronze",
                        schema = "sales",
                        table = "orderventlog",
                        partition_column= "date_partition",)