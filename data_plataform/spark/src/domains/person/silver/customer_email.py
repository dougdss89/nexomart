
from pyspark.sql import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.email import EmailFlagTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.toboolean import NormalizeToBoolean
from spark.src.transformers.totimestamp import NormalizeToTimestamp

def ingestion_customer_email_silver(spark: SparkSession) -> dict:
    
    """  Extract customer email data from raw to silver layer
         Applying data transformations and email validation.    
    """
    
    reader = IncrementalReader(LoggingReader(DeltaTableReader(layer = "bronze")), layer= "silver")
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeWriter(validator=validator,
                                            merge_keys=["customer_email_id", 
                                                        "customer_id",],
                                            cluster_by = ["customer_id"],                                           
                                        ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["customer_email_id", "customer_id"])),
            LoggingTransformer(EmailFlagTransformer(["customer_email"])),
                       
            LoggingTransformer(NormalizeToBoolean(["is_primary"])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(AuditTransformer(layer="silver")),
            
        ]
    )
    
    df = transform.transform(reader.read(spark, schema= "person", table = "customer_email"))
    
    return writer.write(spark, df, layer = "silver", schema = "person", table = "customer_email")