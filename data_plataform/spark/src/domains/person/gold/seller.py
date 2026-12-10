import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from spark.src.common.reader import DeltaTableReader, LoggingReader
from spark.src.common.transformer import CompositeTransformer, LoggingTransformer
from spark.src.common.writer import DeltaTableWriter, LoggingWriter
from spark.src.domains.person.rules.sellerabc import SellerAbcTransformer
from spark.src.domains.person.rules.sellercountry import SellerCountryTransformer
from spark.src.domains.person.rules.sellerlifecycle import SellerLifecycleTransformer
from spark.src.domains.person.rules.sellerquality import SellerQualityTransformer
from spark.src.domains.person.rules.sellerrisk import SellerRiskTransformer
from spark.src.domains.person.rules.sellervalue import SellerValueTransformer
from spark.src.transformers.audit import AuditTransformer

GOLD_COLUMNS = [
    "seller_id",
    "seller_name",
    "last_name",
    "information_sellertype",
    "commission_rate",
    "country_id",
    "country_name",
    "country_code",
    "country_region",
    "country_address_mismatch",
    "metrics_count_orders",
    "metrics_total_items_sold",
    "metrics_total_gross_revenue",
    "metrics_average_rating",
    "metrics_chargeback_rate",
    "risk_tier",
    "is_toxic_partner",
    "is_toxic_active",
    "avg_order_value",
    "items_per_order",
    "annual_revenue",
    "platform_revenue",
    "abc_class",
    "revenue_rank",
    "tenure_days",
    "days_since_last_sale",
    "lifecycle_stage",
    "bank_data_valid",
    "document_type_mismatch",
    "support_email_valid",
    "dq_issue_count",
    "has_dq_issue",
    "is_active",
    "reference_date",
    "_ingested_at",
    "_source_layer",
]


def build_seller_gold(
    sellers: DataFrame, countries: DataFrame, reference_date: str | None = None
) -> DataFrame:
    """Silver -> Gold transformations for person.seller_profile, split from the job so they can be
    tested on small DataFrames without Delta or MinIO. Returns exactly GOLD_COLUMNS."""

    transform = CompositeTransformer(
        [
            LoggingTransformer(SellerCountryTransformer(countries)),
            LoggingTransformer(SellerRiskTransformer()),
            LoggingTransformer(SellerValueTransformer()),
            LoggingTransformer(SellerAbcTransformer()),
            LoggingTransformer(SellerLifecycleTransformer(reference_date=reference_date)),
            LoggingTransformer(SellerQualityTransformer()),
            LoggingTransformer(AuditTransformer(layer="gold")),
        ]
    )

    df = transform.transform(sellers)

    return df.withColumn(
        "reference_date", F.lit(reference_date).cast("date") if reference_date else F.current_date()
    ).select(*GOLD_COLUMNS)


def ingestion_seller_gold(spark: SparkSession, reference_date: str | None = None) -> dict:
    """Silver -> Gold for person.seller_profile, recomputed in full on every run."""

    reader = LoggingReader(DeltaTableReader(layer="silver"))
    
    writer = LoggingWriter(
        DeltaTableWriter(
            mode="overwrite",
            partition_column="country_code",
            options={"optimizeWrite": "true"},
        )
    )

    df = build_seller_gold(
        reader.read(spark, schema="person", table="seller"),
        reader.read(spark, schema="person", table="countryregion"),
        reference_date,
    )

    return writer.write(spark, df, layer="gold", schema="person", table="seller_profile")
