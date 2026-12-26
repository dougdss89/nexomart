from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.domains.marketing.silver.schemas import MARKETING_CREATIVE_SCHEMA
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_advertise_silver(spark: SparkSession) -> dict:
    reader = LoggingReader(
        IncrementalReader(
            DeltaTableReader(
                layer="bronze",
            ),
            layer="silver",
        )
    )

    validator = NoduplicateMergeKeysValidator()

    writer = LoggingWriter(
        DeltaMergeWriter(
            merge_keys=["ad_id"],
            validator=validator,
            schema_evolution=True,
            cluster_by=[
                "ad_group_id",
                "ad_id",
            ],
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.properties.defaults.enableDeletionVectors": "true",
            },
        )
    )

    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["ad_id", "ad_group_id"])),
            LoggingTransformer(
                ParseJsonTransformer(
                    ["creative_data"],
                    schemas={"creative_data": MARKETING_CREATIVE_SCHEMA},
                )
            ),
            LoggingTransformer(FlattenTransformer(["creative_data"])),
            LoggingTransformer(
                CleanStringsTransformer(
                    ["ad_status", "media_type"],
                )
            ),
            LoggingTransformer(
                FillNullValues(
                    ["ad_status", "media_type"],
                )
            ),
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
            table="advertise",
        )
    )

    return writer.write(
        spark,
        df,
        schema="marketing",
        layer="silver",
        table="advertise",
    )
