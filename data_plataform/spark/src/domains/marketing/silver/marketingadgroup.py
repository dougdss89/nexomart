from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.domains.marketing.silver.schemas import MARKETING_ADGROUP_TARGETING_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp
from spark.src.transformers.toupper import NormalizeStringUpperCase

def ingestion_marketingadgroup_silver(spark: SparkSession) -> dict:
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer= "silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys= ["ad_group_id"],
                                            cluster_by=["ad_group_id",
                                                        "campaign_id"],
                                            validator= validator,
                                            track_columns=["external_id", 
                                                           "ad_group_name"],
                                            schema_evolution= True,
                                            effective_column= "updated_at",
                                            spark_conf={
                                                "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                "spark.databricks.delta.autoCompact.enabled": "true",
                                                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
                                            }))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["ad_group_id"])),
            LoggingTransformer(ParseJsonTransformer(["targeting_criteria"], 
                                                    schemas={"targeting_criteria": MARKETING_ADGROUP_TARGETING_SCHEMA},)),
            
            LoggingTransformer(FlattenTransformer(["targeting_criteria"])),
            
            LoggingTransformer(CleanStringsTransformer(["device_types",
                                                        "ad_group_name",
                                                        "external_id",
                                                        "geo_location",])),
                        
            LoggingTransformer(FillNullValues(["device_types",
                                                "ad_group_name",
                                                "external_id",
                                                "geo_location",])),
            
            LoggingTransformer(NormalizeStringUpperCase(["ad_group_name"])),
            
            LoggingTransformer(KeepLatestTransformer(["ad_group_id"])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "bronze",
                                        table= "marketingadgroup",))
    
    return writer.write(spark,
                        df,
                        layer= "silver",
                        schema= "marketing",
                        table= "marketingadgroup",)