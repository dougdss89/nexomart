from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, TimestampType

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.domains.humanresources.silver.schemas import EMPLOYEE_ROLE_ATTRIBUTES_DDL
from spark.src.transformers.cleanstringcolumns import CastTypesTransformer, CleanStringsTransformer
from spark.src.transformers.email import EmailFlagTransformer
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.nest import NestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.totimestamp import NormalizeToTimestamp


def ingestion_hremployee_silver(spark: SparkSession) -> dict:
    reader = IncrementalReader(LoggingReader(DeltaTableReader(layer="bronze")), layer="silver")
    validator = NoduplicateMergeKeysValidator()
    writer = LoggingWriter(
        DeltaMergeWriter(
            merge_keys=["employee_id"],
            validator=validator,
            schema_evolution=True,
            cluster_by=["department_id", "jobrole_id"],
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
                "spark.databricks.delta.merge.mergeSchema.enabled": "true",
                "spark.databricks.delta.schema.autoMerge.enabled": "true",
            },
        )
    )
    transform = CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(["employee_id"])),
            LoggingTransformer(
                CastTypesTransformer(
                    {
                        "state_province_id": IntegerType(),
                        "manager_id": IntegerType(),
                        "effective_enddate": TimestampType(),
                    },
                )
            ),
            LoggingTransformer(EmailFlagTransformer(["email"])),
            LoggingTransformer(
                ParseJsonTransformer(
                    ["role_attributes"],
                    schemas={"role_attributes": EMPLOYEE_ROLE_ATTRIBUTES_DDL},
                )
            ),
            LoggingTransformer(NestTransformer("role_attributes")),
            LoggingTransformer(FlattenTransformer(["role_attributes_nested"])),
            LoggingTransformer(
                NormalizeToDecimal(
                    ["role_attributes_annual_bonus_target_pct", "role_attributes_approval_limit"]
                )
            ),
            LoggingTransformer(
                NormalizeToTimestamp(
                    [
                        "birthdate",
                        "hire_date",
                        "created_at",
                        "enddate",
                        "effective_startdate",
                        "effective_enddate",
                        "updated_at",
                    ]
                )
            ),
            LoggingTransformer(
                CleanStringsTransformer(
                    [
                        "first_name",
                        "last_name",
                        "loginid",
                        "email",
                    ]
                )
            ),
        ]
    )

    df = transform.transform(reader.read(spark, schema="humanresources", table="employee"))

    return writer.write(spark, df, layer="silver", schema="humanresources", table="employee")
