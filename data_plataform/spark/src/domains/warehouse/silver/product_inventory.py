from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.domains.warehouse.schema.schemas import WAREHOUSE_INVENTORY_ATTRIBUTES_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp
from spark.src.transformers.unknownjsonkeys import UnknownJsonKeysTransformer

def ingestion_product_inventory_silver(spark: SparkSession) -> dict:
    
    """
        Extract data from productinventory bronze layer to silver
        applying some data transformations, validations and adding auditing
        to table
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer= "silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys=["inventory_id"],
                                            validator = validator,
                                            track_columns= ["bin_code",
                                                            "lot_number",],
                                            effective_column= "updated_at",
                                            schema_evolution= True,
                                            cluster_by= ["product_id",
                                                        "warehouselocation_id",
                                                        "bin_code",
                                                        "expiration_date",],
                                            spark_conf={
                                                "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                "spark.databricks.delta.autoCompact.enabled": "true",
                                                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",},
                                             ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["inventory_id"])),
            LoggingTransformer(ParseJsonTransformer(["attributes"],
                                                    schemas={"attributes": WAREHOUSE_INVENTORY_ATTRIBUTES_SCHEMA},)),
            
            LoggingTransformer(UnknownJsonKeysTransformer("attributes", 
                                                        expected_ddl= WAREHOUSE_INVENTORY_ATTRIBUTES_SCHEMA,)),
            
            LoggingTransformer(FlattenTransformer(["attributes"])),
            LoggingTransformer(NormalizeToTimestamp(["created_at",
                                                    "updated_at",
                                                    "last_restock_date",
                                                    "modified_date",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))
            
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "warehouse",
                                        table= "productinventory",))
    
    return writer.write(spark,
                        df= df,
                        layer= "silver",
                        schema= "warehouse",
                        table= "productinventory")