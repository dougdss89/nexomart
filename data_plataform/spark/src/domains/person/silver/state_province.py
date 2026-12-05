from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.tolower import NormalizeString
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_state_province_silver(spark: SparkSession) -> dict:
    
    """ Extract state_province table data from bronze layer 
        to silver layer.
    """
    
    reader = IncrementalReader(LoggingReader(DeltaTableReader(layer = "bronze")), layer= "silver")
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeWriter(merge_keys= ["state_province_id"],
                                            validator= validator,
                                            cluster_by= ["state_province_id", 
                                                         "state_province_code",],
                                            schema_evolution= True,
                                        ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(NormalizeString(["state_province_name", 
                                                "state_province_code",])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(KeepLatestTransformer(["state_province_id"])),
            
            LoggingTransformer(AuditTransformer(layer="silver")),
        ]
    )
    
    df = transform.transform(reader.read(spark, schema= "person", table= "stateprovince"))
    
    return writer.write(spark, df, layer= "silver", schema= "person", table= "stateprovince")
    