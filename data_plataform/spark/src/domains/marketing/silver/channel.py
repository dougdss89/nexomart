from pyspark.sql.session import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeHistory, LoggingWriter
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.cleanstringcolumns import CleanStringsTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.tolower import NormalizeString
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_channel_silver(spark: SparkSession) -> dict:
    reader = LoggingReader(IncrementalReader(DeltaTableReader(layer="bronze"), layer="silver"))

    validator = NoduplicateMergeKeysValidator()

    writer = LoggingWriter(
        DeltaMergeHistory(
            merge_keys=["channel_id"],
            track_columns=[
                "channel_name",
                "platform_name",
            ],
            validator=validator,
            effective_column="upated_at",
            schema_evolution=True,
            cluster_by=[
                "channel_id",
                "channel_name",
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
            LoggingTransformer(KeepLatestTransformer(["channel_id"])),
            LoggingTransformer(
                FillNullValues(
                    ["channel_name", "channel_group"],
                )
            ),
            LoggingTransformer(
                CleanStringsTransformer(
                    [
                        "channel_name",
                        "channel_group",
                    ]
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
            table="channel",
        ),
    )

    return writer.write(
        spark,
        df,
        layer="silver",
        schema="markerting",
        table="channel",
    )
