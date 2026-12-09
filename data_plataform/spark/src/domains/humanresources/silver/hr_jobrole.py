from pyspark.sql import SparkSession, DataFrame

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp

def ingestion_hrjobrole_silver(spark: SparkSession) -> dict:
    
    """ Bronze to Silver. Transformation for humanresources.jobrole
        Applying data transfrorm and merge
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer = "bronze"), layer = "silver"))
    validator = NoduplicateMergeKeysValidator()
    writer = LoggingWriter(DeltaMergeWriter(merge_keys=["jobrole_id"],
                                            validator=validator,
                                            schema_evolution=True,
                                            cluster_by=["job_title"],
                                            spark_conf={
                                                "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                "spark.databricks.delta.autoCompact.enabled": "true",
                                            },
                                    ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["jobrole_id"])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver")),            
        ]
    )
    
    df = transform.transform(reader.read(spark, 
                                         schema="humanresources", 
                                         table="jobrole"))
    
    return writer.write(spark, 
                        df, 
                        layer= "silver", 
                        schema = "humanresources",
                        table = "jobrole",)