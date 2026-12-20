from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer

def ingestion_specialoffer_product_raw(spark: SparkSession) -> dict:
    
    """ Extract specialoffer_product data from landing layer to 
        raw layer adding metadata columns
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
            AuditTransformer(layer = "bronze"),
            MetadataTransformer(dataset= "sales_specialoffer_product",),
            
        ]
    )
    
    df = metadata.transform(reader.read(spark,
                                        schema= "sales",
                                        table= "specialoffer_product",))
    
    return writer.write(spark, 
                        df,
                        layer= "bronze",
                        schema= "sales",
                        table= "specialoffer_product",
                        partition_column= "date_partition",)