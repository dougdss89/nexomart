from datetime import date, datetime
from decimal import Decimal

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from spark.src.domains.person.gold.seller import GOLD_COLUMNS, build_seller_gold  # noqa: E402

SILVER_DDL = (
    "seller_id long, seller_name string, last_name string, social_number string, "
    "opened_date timestamp, commission_rate decimal(19,4), country_id long, is_active boolean, "
    "information_sellertype string, information_support_email string, "
    "bank_account_agency string, bank_account_account_number string, bank_account_bank_code string, "
    "address_country string, metrics_count_orders long, metrics_total_items_sold long, "
    "metrics_total_gross_revenue decimal(19,4), metrics_average_rating decimal(19,4), "
    "metrics_chargeback_rate decimal(19,4), metrics_date_first_sale string, "
    "metrics_date_last_sale string"
)
OPENED = datetime(2020, 1, 1)


def _seller(
    seller_id, country_id=1, revenue="1000.00", chargeback="0.02", rating="4.5", active=True
):
    return (
        seller_id,
        "magalu",
        "co.",
        "12345678000199",
        OPENED,
        Decimal("0.1"),
        country_id,
        active,
        "business",
        "support@magalu.com.br",
        "1448",
        "48981-0",
        "237",
        "brasil",
        100,
        400,
        Decimal(revenue),
        Decimal(rating),
        Decimal(chargeback),
        "2020-02-01",
        "2026-12-01",
    )


@pytest.fixture(scope="module")
def spark():
    try:
        s = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    except Exception as exc:
        pytest.skip(f"Spark session unavailable: {exc}")
    yield s
    s.stop()


def _gold(spark, sellers, reference_date="2026-12-05"):
    countries = spark.createDataFrame(
        [(1, "brazil", "bra", "south america"), (11, "japan", "jpn", "asia")],
        "country_id long, country_name string, country_code string, countryregion string",
    )
    df = spark.createDataFrame(sellers, SILVER_DDL)
    return build_seller_gold(df, countries, reference_date)


def test_gold_has_exactly_the_gold_columns_in_order(spark):
    assert _gold(spark, [_seller(1)]).columns == GOLD_COLUMNS


def test_one_row_per_seller(spark):
    out = _gold(spark, [_seller(1), _seller(2, country_id=11), _seller(3, country_id=99)])

    assert out.count() == 3


def test_reference_date_is_the_given_date(spark):
    out = _gold(spark, [_seller(1)], reference_date="2026-12-05").first()

    assert out["reference_date"] == date(2026, 12, 5)


def test_reference_date_defaults_to_today(spark):
    out = _gold(spark, [_seller(1)], reference_date=None).first()

    assert out["reference_date"] == date.today()


def test_enrichments_reach_the_gold_row(spark):
    rows = {
        r["seller_id"]: r.asDict()
        for r in _gold(
            spark, [_seller(1), _seller(2, country_id=11, chargeback="0.70", rating="1.2")]
        ).collect()
    }

    assert rows[1]["country_name"] == "brazil" and rows[1]["country_address_mismatch"] is False
    assert rows[1]["risk_tier"] == "low" and rows[1]["avg_order_value"] == 10.0
    assert rows[1]["lifecycle_stage"] == "active" and rows[1]["has_dq_issue"] is False
    assert rows[2]["country_name"] == "japan" and rows[2]["country_address_mismatch"] is True
    assert rows[2]["is_toxic_active"] is True
    assert {rows[1]["abc_class"], rows[2]["abc_class"]} <= {"A", "B", "C"}


def test_gold_audit_columns(spark):
    out = _gold(spark, [_seller(1)]).first()

    assert out["_source_layer"] == "gold" and out["_ingested_at"] is not None
