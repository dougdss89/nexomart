
from pyspark.sql import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp

def ingestion_product_category_silver(spark: SparkSession) -> dict:
    
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer= "bronze"), layer="silver"))
    
    validator = NoduplicateMergeKeysValidator()
    
    writer = LoggingWriter(DeltaMergeHistory(merge_keys=["category_id"],
                                            track_columns=["category_name"],
                                            validator= validator,
                                            schema_evolution= True,
                                            cluster_by=["category_id",
                                                        "category_name",],
                                            spark_conf={
                                                        "spark.databricks.delta.optimizeWrite.enabled": "true",
                                                        "spark.databricks.delta.autoCompact.enabled": "true",
                                                        "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",}
                                            ))
    
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["category_id"])),
            LoggingTransformer(FillNullValues(["category_name"])),
            LoggingTransformer(CleanStringsTransformer(["category_name"])),
            LoggingTransformer(NormalizeToTimestamp(
                [
                    "created_date",
                    "updated_at",
                    "created_at"
                ]
            )),
            LoggingTransformer(AuditTransformer(layer= "silver"))
            
        ]
    )
    
    df = transform.transform(reader.read(spark,
                                        schema= "product",
                                        table = "productcategory",))
    
    return writer.write(spark,
                        df, 
                        layer= "silver",
                        schema= "product",
                        table= "productcategory",
                    )