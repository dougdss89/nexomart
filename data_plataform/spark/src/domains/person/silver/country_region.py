from pyspark.sql import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.tolower import NormalizeString
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_countryregion_silver(spark: SparkSession) -> dict:
    
    """ Ingestion data from raw to silver layer applying data transformations
    
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer = "bronze"), layer="silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeWriter(validator=validator,
                                            merge_keys=["country_id"],
                                            
                                            cluster_by=["country_id",
                                                        "countryregion",],
                                            schema_evolution= True,
                                            
                                            spark_conf={
                                                "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                "spark.databricks.delta.autoCompact.enabled": "true",
                                            },
                                                                    ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["country_id"])),
            LoggingTransformer(NormalizeString(["country_name",
                                                "country_code",
                                                "countryregion",])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(AuditTransformer(layer = "silver")),
        ]
    )
    
    df = transform.transform(reader.read(spark, schema="person", table="countryregion"))
    
    return writer.write(spark, df, layer="silver", schema= "person", table = "countryregion")