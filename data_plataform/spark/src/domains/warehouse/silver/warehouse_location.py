from pyspark.sql.session import SparkSession

from spark.jobs.advworks.silver_layer_advworks_scripts.advfact_sales import fillNullValues
from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.domains.warehouse.schema.schemas import WAREHOUSE_CAPABILITIES_SCHEMA, WAREHOUSE_GEO_LOCATION_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.totimestamp import NormalizeToTimestamp
from spark.src.transformers.unknownjsonkeys import UnknownJsonKeysTransformer

def ingestion_warehouse_location_silver(spark: SparkSession) -> dict:
    
    """ 
        Extract data from warehouse location bronze layer
        applying some transformations, normalizations and 
        adding metadata audit columns
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer= "silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys=["warehouselocation_id"],
                                            effective_column= "updated_at",
                                            track_columns=["transaction_code",
                                                           "warehousename",
                                                           "costrate",
                                                           "availability",],
                                            cluster_by= ["warehouselocation_id"],
                                            validator= validator,
                                            schema_evolution= True,
                                            spark_conf={
                                                    "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                    "spark.databricks.delta.autoCompact.enabled": "true",
                                                    "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",},
                                        ))

    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["warehouselocation_id"])),
            LoggingTransformer(
                ParseJsonTransformer(
                    ["capabilities", "geo_location"],
                    schemas={
                        "capabilities": WAREHOUSE_CAPABILITIES_SCHEMA,
                        "geo_location": WAREHOUSE_GEO_LOCATION_SCHEMA,
                    },
                )
            ),
            LoggingTransformer(UnknownJsonKeysTransformer("capabilities",
                                                          expected_ddl= WAREHOUSE_CAPABILITIES_SCHEMA,)),
            LoggingTransformer(UnknownJsonKeysTransformer("geo_location",
                                                          expected_ddl= WAREHOUSE_GEO_LOCATION_SCHEMA,)),
            LoggingTransformer(FlattenTransformer(["capabilities",
                                                   "geo_location",])),
            
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(CleanStringsTransformer(["warehousename",
                                                        "address",
                                                        "city_name",
                                                        "address_line",
                                                        "state_province_name"
                                                        "bin",
                                                        "aisle",
                                                        "shelf",])),
            
            LoggingTransformer(FillNullValues(["warehousename",
                                                        "address",
                                                        "city_name",
                                                        "address_line",
                                                        "state_province_name",
                                                        "bin",
                                                        "aisle",
                                                        "shelf",])),
            
            LoggingTransformer(NormalizeToDecimal(["costrate",
                                                   "availability",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "warehouse",
                                        table= "warehouselocation",))
    
    return writer.write(spark,
                        df= df,
                        schema= "warehouse",
                        layer= "silver",
                        table= "warehouselocation",)