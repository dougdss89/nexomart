from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader, ParquetLandingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, DeltaMergeWriter, LoggingWriter
from spark.src.domains.marketing.silver.schemas import MARKETING_MKTSETTINGS_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.tolower import NormalizeString
from spark.src.transformers.totimestamp import NormalizeToTimestamp

def ingestion_marketcampaign_silver(spark: SparkSession) -> dict:
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer= "silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys=["campaign_id"],
                                            track_columns=["campaign_name",
                                                           "utm_campaign",
                                                           "budget_type"],
                                            effective_column= "updated_at",
                                            validator= validator,
                                            cluster_by= ["channel_id", 
                                                         "budget_type",],
                                            schema_evolution= True,
                                            spark_conf={
                                                "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                "spark.databricks.delta.autoCompact.enabled": "true",
                                                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",},
                                            ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["campaign_id"])),
            LoggingTransformer(ParseJsonTransformer(["mktsettings"], 
                                                    schemas= {"mktsettings": MARKETING_MKTSETTINGS_SCHEMA}),),
            
            LoggingTransformer(FlattenTransformer(["mktsettings"])),
            
            LoggingTransformer(NormalizeString(["campaign_name",
                                                "utm_campaign",
                                                "budge_type",
                                                "status",
                                                "bidding_strategy",
                                                "ad_schedule", 
                                                "conversion_goal", 
                                                "objective", 
                                                "target_audience",])),
            
            LoggingTransformer(NormalizeToDecimal(["target_cpa", 
                                                   "target_roas", 
                                                   "total_budget",])),

            
            LoggingTransformer(NormalizeToTimestamp(["start_date",
                                                     "end_date",
                                                     "created_at",
                                                     "updated_at"])),
            
            LoggingTransformer(FillNullValues(["campaign_name",
                                                "utm_campaign",
                                                "budge_type",
                                                "status",
                                                "bidding_strategy",
                                                "ad_schedule", 
                                                "conversion_goal", 
                                                "objective", 
                                                "target_audience",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))
            
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "bronze",
                                        table= "marketcampaign",))
    
    return writer.write(spark,
                        df,
                        layer= "silver",
                        schema= "bronze",
                        table= "marketcampaign",)