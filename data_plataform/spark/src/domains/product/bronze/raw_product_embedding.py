from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import LoggingReader, ParquetLandingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.metadata import MetadataTransformer

def ingestion_product_embedding_raw(spark: SparkSession) -> dict:
    
    reader = IncrementalReader(LoggingReader(ParquetLandingReader()))
    
    writer = LoggingWriter(DeltaTableWriter(spark_conf=
                                            {
                                            "spark.databricks.delta.optimizeWrite.enabled": "true",
                                            "spark.databricks.delta.autoCompact.enabled": "true",
                                        }))
    
    metadata = CompositeTransformer(
        [
            LoggingTransformer(AuditTransformer(layer = "bronze")),
            LoggingTransformer(MetadataTransformer(dataset= "product_product_embedding")),
        ]
    )
    
    df = metadata.transform(reader.read(spark, 
                                        schema= "product", 
                                        table= "product_embedding",
                                ))
    
    return writer.write(spark, 
                        df, 
                        layer= "bronze", 
                        schema= "product", 
                        table="product_embedding",
                        partition_column= "date_partition",
                    )