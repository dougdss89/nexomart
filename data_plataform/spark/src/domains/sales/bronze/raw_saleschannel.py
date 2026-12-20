from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer

def ingestion_saleschannel_raw(spark: SparkSession) -> dict:
    
    """ Ingestion data from saleschannel landing layer to 
        raw layer adding metadata columns.

    """
    
    reader = IncrementalReader(LoggingReader(ParquetLandingReader()))
    metadata = LoggingTransformer(CompositeTransformer(
        [
            AuditTransformer(layer = "bronze"),
            MetadataTransformer(dataset= "sales_saleschannel",),
        ]
    ))
    
    writer = LoggingWriter(
        DeltaTableWriter(
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
            }
        )
    )
    
    df = metadata.transform(reader.read(spark, 
                                        schema= "sales", 
                                        table= "saleschannel",))
    
    return writer.write(spark, 
                        df,
                        layer = "bronze",
                        schema = "sales",
                        table= "saleschannel",
                        partition_column= "date_partition")