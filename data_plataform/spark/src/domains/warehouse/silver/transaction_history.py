from math import exp
from asyncpg import NonUniqueKeysInAJsonObjectError
from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.domains.warehouse.schema.schemas import WAREHOUSE_TRACEABILITY_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.email import EmailFlagTransformer
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.totimestamp import NormalizeToTimestamp
from spark.src.transformers.unknownjsonkeys import UnknownJsonKeysTransformer

def ingestion_warehouse_transaction_history_silver(spark: SparkSession) -> dict:
    
    """ Extract transactionhistory data from bronze layer to 
        silver layer applying some data transformation, normalization and metadata 
        lineage to table
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer="silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeWriter(merge_keys=["transaction_id",
                                                        "product_id",],
                                            schema_evolution= True,
                                            cluster_by=["transaction_id",
                                                        "product_id",
                                                        "transactiontype_id",],
                                            validator=validator,
                                            spark_conf={
                                                        "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                        "spark.databricks.delta.autoCompact.enabled": "true",
                                                        "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",},
                                        ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["transaction_id"])),
            LoggingTransformer(ParseJsonTransformer(["traceabilty_info"],
                                                    schemas={"traceability_info": WAREHOUSE_TRACEABILITY_SCHEMA})),
            
            LoggingTransformer(UnknownJsonKeysTransformer("traceability_info", 
                                                          expected_ddl= WAREHOUSE_TRACEABILITY_SCHEMA)),
            
            LoggingTransformer(FlattenTransformer(["traceability_info"])),
            LoggingTransformer(NormalizeToTimestamp(["transaction_date",
                                                     "created_at",
                                                     "updated_at",])),
            LoggingTransformer(NormalizeToDecimal(["actual_cost",
                                                   "temp_at_scan",])),
            LoggingTransformer(EmailFlagTransformer(["performed_by_user"])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))            
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "warehouse",
                                        table= "transactioninventory",))
    
    return writer.write(spark,
                        df=df,
                        layer= "silver",
                        schema= "silver",
                        table= "transactioninventory",)