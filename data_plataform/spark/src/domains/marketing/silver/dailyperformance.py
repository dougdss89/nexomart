from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.domains.marketing.silver.schemas import MARKETING_DAILYPERFORMANCE_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_dailyperformance_silver(spark: SparkSession) -> dict:
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer="bronze"), layer="silver"))

    validator = NoduplicateMergeKeysValidator()

    writer = LoggingWriter(
        DeltaMergeWriter(
            merge_keys=["performance_id"],
            schema_evolution=True,
            cluster_by=[
                "date_ref",
                "campaign_id",
                "ad_group_id",
            ],
            validator=validator,
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
            },
        )
    )

    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["performance_id"])),
            LoggingTransformer(
                ParseJsonTransformer(
                    ["metrics"],
                    schemas={"metrics": MARKETING_DAILYPERFORMANCE_SCHEMA},
                )
            ),
            LoggingTransformer(FlattenTransformer(["metrics"])),
            LoggingTransformer(
                NormalizeToTimestamp(
                    [
                        "created_at",
                        "updated_at",
                    ]
                )
            ),
            LoggingTransformer(AuditTransformer(layer="silver")),
        ]
    )

    df = transform.transform(
        reader.read(
            spark,
            schema="marketing",
            table="dailyperformance",
        )
    )

    return writer.write(
        spark,
        df,
        layer="silver",
        schema="marketing",
        table="dailyperformance",
    )
