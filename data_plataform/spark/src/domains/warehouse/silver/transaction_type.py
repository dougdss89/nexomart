from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp

def ingestion_warehouse_transaction_type_silver(spark: SparkSession) -> dict:
    
    """ 
        Extract data from transactiontype bronze layer to silver
        applying some data transformation, normalization and adding
        metadata audit column
    """
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer= "silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys=["transactiontype_id"],
                                            effective_column= "updated_at",
                                            track_columns=["transaction_code",
                                                           "transaction_name",
                                                           "description",
                                                           "action_effect",],
                                            cluster_by= ["transactiontype_id",
                                                         "transaction_code",],
                                            validator= validator,
                                            schema_evolution= True,
                                            spark_conf={
                                                        "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                        "spark.databricks.delta.autoCompact.enabled": "true",
                                                        "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",},
                                        ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["transactiontype_id"])),
            LoggingTransformer(CleanStringsTransformer(["transaction_name",
                                                        "description",])),
            LoggingTransformer(NormalizeToTimestamp(["valid_from",
                                                     "valid_to",
                                                     "created_at",
                                                     "updated_at",])),
            
            LoggingTransformer(AuditTransformer(layer= "silver"))

        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "warehouse",
                                        table= "transactiontype",))
    
    return writer.write(spark,
                        df = df,
                        layer= "silver",
                        schema= "warehouse",
                        table= "transactiontype,")