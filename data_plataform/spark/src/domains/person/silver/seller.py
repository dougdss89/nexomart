from pyspark.sql import SparkSession

from spark.src.common.incremental_reader import IncrementalReader
from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.table_validator import NoduplicateMergeKeysValidator
from spark.src.common.transformer import BaseTransformer, CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaMergeWriter, LoggingWriter
from spark.src.domains.person.silver.schemas import SELLER_DEMOGRAPHICS_DDL
from spark.src.transformers.audit import AuditTransformer
from spark.src.transformers.explode import ExplodeTransformer
from spark.src.transformers.fillnullvalues import FillNullValues
from spark.src.transformers.flatten import FlattenTransformer
from spark.src.transformers.keeplatestkey import KeepLatestTransformer
from spark.src.transformers.nest import NestTransformer
from spark.src.transformers.parseJson import ParseJsonTransformer
from spark.src.transformers.toDecimal import NormalizeToDecimal
from spark.src.transformers.tolower import NormalizeString
from spark.src.transformers.totimestamp import NormalizeToTimestamp

# Columns that exist only in part of the rows (see SELLER_DEMOGRAPHICS_DDL); null becomes
# "Not Available", same as the customer silver.
SELLER_FILL_COLUMNS = [
    "bank_account_bank_name",
    "bank_account_transfer_key",
    "address_street_number",
]

SELLER_DECIMAL_COLUMNS = [
    "commission_rate",
    "metrics_average_rating",
    "metrics_chargeback_rate",
    "metrics_total_gross_revenue",
]


def build_seller_silver_transformer() -> BaseTransformer:
    """Bronze -> Silver transformations for person.seller, split from the job so they can be
    tested on a small DataFrame without Delta or MinIO."""

    return CompositeTransformer(
        [
            LoggingTransformer(KeepLatestTransformer(keys=["seller_id"])),
            LoggingTransformer(NormalizeString(["demographics"])),
            # Fixed schema: inferring it from the full table does not fit in memory.
            LoggingTransformer(
                ParseJsonTransformer(
                    ["demographics"],
                    schemas={"demographics": SELLER_DEMOGRAPHICS_DDL},
                )
            ),
            LoggingTransformer(FlattenTransformer(["demographics"])),
            # address is a one-element array: explode it, then open the struct. A seller with
            # more than one address would repeat seller_id and the merge validator fails loudly.
            LoggingTransformer(ExplodeTransformer("address")),
            # Nest first so the fields come out as address_city, address_address_line... like the
            # customer silver, not as bare city/country.
            LoggingTransformer(NestTransformer("address")),
            LoggingTransformer(FlattenTransformer(["address_nested"])),
            LoggingTransformer(
                NormalizeToTimestamp(
                    [
                        "opened_date",
                        "created_at",
                        "updated_at",
                    ]
                )
            ),
            LoggingTransformer(NormalizeToDecimal(SELLER_DECIMAL_COLUMNS)),
            LoggingTransformer(FillNullValues(SELLER_FILL_COLUMNS)),
            LoggingTransformer(
                NormalizeString(
                    [
                        "seller_name",
                        "last_name",
                        *SELLER_FILL_COLUMNS,
                    ]
                )
            ),
            LoggingTransformer(AuditTransformer(layer="silver")),
        ]
    )


def ingestion_seller_silver(spark: SparkSession) -> dict:
    """Ingestion seller data from bronze to silver applying data transformations."""

    reader = IncrementalReader(LoggingReader(DeltaTableReader(layer="bronze")), layer="silver")

    validator = NoduplicateMergeKeysValidator()

    writer = LoggingWriter(
        DeltaMergeWriter(
            validator=validator,
            merge_keys=["seller_id"],
            cluster_by=[
                "seller_id",
                "date_partition",
            ],
            spark_conf={
                "spark.databricks.delta.optimizeWrite.enabled": "true",
                "spark.databricks.delta.autoCompact.enabled": "true",
            },
            schema_evolution=True,
        )
    )

    df = build_seller_silver_transformer().transform(
        reader.read(spark, schema="person", table="seller")
    )

    return writer.write(spark, 
                        df, 
                        layer="silver", 
                        schema="person", 
                        table="seller",)
