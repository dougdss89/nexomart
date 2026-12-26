from datetime import datetime
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession

from spark.src.domains.person.rules.sellerabc import SellerAbcTransformer
from spark.src.domains.person.rules.sellerlifecycle import SellerLifecycleTransformer
from spark.src.domains.person.rules.sellerquality import SellerQualityTransformer
from spark.src.domains.person.rules.sellerrisk import SellerRiskTransformer
from spark.src.domains.person.rules.sellervalue import SellerValueTransformer


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .config("spark.ui.enabled", "false")  # type: ignore
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    yield s
    s.stop()


def rows(df):
    return {r["seller_id"]: r.asDict() for r in df.collect()}


def test_risk(spark):
    df = spark.createDataFrame(
        [
            (1, Decimal("0.02"), Decimal("4.5"), True),
            (2, Decimal("0.70"), Decimal("1.2"), True),
            (3, Decimal("0.70"), Decimal("4.5"), True),
            (4, None, Decimal("4.5"), True),
            (5, Decimal("0.70"), Decimal("1.2"), False),
        ],
        "seller_id long, metrics_chargeback_rate decimal(19,4), metrics_average_rating decimal(19,4), is_active boolean",
    )
    o = rows(SellerRiskTransformer().transform(df))
    assert o[1]["risk_tier"] == "low" and o[1]["is_toxic_partner"] is False
    assert o[2]["risk_tier"] == "high" and o[2]["is_toxic_active"] is True
    assert o[3]["risk_tier"] == "medium" and o[3]["is_toxic_partner"] is False
    assert o[4]["risk_tier"] == "unknown"
    assert o[5]["is_toxic_partner"] is True and o[5]["is_toxic_active"] is False


def test_value(spark):
    df = spark.createDataFrame(
        [
            (1, 100, 400, Decimal("10000.00"), "2020-01-01", "2022-01-01", Decimal("0.1")),
            (2, 0, 0, Decimal("10.00"), "2020-01-01", "2022-01-01", Decimal("0.1")),
            (3, 10, 20, Decimal("500.00"), "2026-01-01", "2026-01-08", Decimal("0.2")),
            (4, 10, 20, Decimal("-5.00"), "2020-01-01", "2022-01-01", Decimal("0.2")),
            (5, 10, 20, Decimal("500.00"), "2022-01-01", "2020-01-01", Decimal("0.2")),
        ],
        "seller_id long, metrics_count_orders long, metrics_total_items_sold long, "
        "metrics_total_gross_revenue decimal(19,4), metrics_date_first_sale string, "
        "metrics_date_last_sale string, commission_rate decimal(19,4)",
    )
    o = rows(SellerValueTransformer().transform(df))
    assert o[1]["avg_order_value"] == 100.0 and o[1]["items_per_order"] == 4.0
    assert o[1]["platform_revenue"] == 1000.0
    assert round(o[1]["annual_revenue"], 2) == round(10000 / (731 / 365), 2)
    assert o[2]["avg_order_value"] is None
    assert o[3]["annual_revenue"] == 500.0  # span < 1 year is not annualised up
    assert o[4]["avg_order_value"] is None and o[4]["platform_revenue"] is None
    assert o[5]["annual_revenue"] is None


def test_abc(spark):
    # revenue 80, 10, 5, 3, 2 -> total 100: shares before = 0, .8, .9, .95, .98
    df = spark.createDataFrame(
        [
            (1, Decimal("80")),
            (2, Decimal("10")),
            (3, Decimal("5")),
            (4, Decimal("3")),
            (5, Decimal("2")),
            (6, None),
            (7, Decimal("-1")),
        ],
        "seller_id long, metrics_total_gross_revenue decimal(19,4)",
    )
    o = rows(SellerAbcTransformer().transform(df))
    assert [o[i]["abc_class"] for i in (1, 2, 3, 4, 5)] == ["A", "B", "B", "C", "C"]
    assert [o[i]["revenue_rank"] for i in (1, 2, 3, 4, 5)] == [1, 2, 3, 4, 5]
    assert o[6]["abc_class"] is None and o[7]["abc_class"] is None and o[6]["revenue_rank"] is None
    assert "_rev" not in SellerAbcTransformer().transform(df).columns


def test_abc_partitioned(spark):
    df = spark.createDataFrame(
        [(1, "a", Decimal("90")), (2, "a", Decimal("10")), (3, "b", Decimal("1"))],
        "seller_id long, grp string, metrics_total_gross_revenue decimal(19,4)",
    )
    o = rows(SellerAbcTransformer(partition_by=["grp"]).transform(df))
    assert o[3]["abc_class"] == "A" and o[3]["revenue_rank"] == 1


def test_lifecycle(spark):
    def d(s):
        return datetime.fromisoformat(s)

    df = spark.createDataFrame(
        [
            (1, d("2026-11-20 00:00:00"), "2026-12-01"),  # new
            (2, d("2020-01-01 00:00:00"), "2026-11-01"),  # active
            (3, d("2020-01-01 00:00:00"), "2026-05-01"),  # lapsing
            (4, d("2020-01-01 00:00:00"), "2024-01-01"),  # churned
            (5, d("2020-01-01 00:00:00"), None),  # unknown
            (6, d("2020-01-01 00:00:00"), "2027-01-01"),
        ],  # future -> unknown
        "seller_id long, opened_date timestamp, metrics_date_last_sale string",
    )
    o = rows(SellerLifecycleTransformer(reference_date="2026-12-05").transform(df))
    assert [o[i]["lifecycle_stage"] for i in range(1, 7)] == [
        "new",
        "active",
        "lapsing",
        "churned",
        "unknown",
        "unknown",
    ]
    assert o[2]["days_since_last_sale"] == 34 and o[1]["tenure_days"] == 15


def test_quality(spark):
    df = spark.createDataFrame(
        [
            (1, "1448", "48981-0", "237", "individual", "123.456.789-10", "support@magalu.com.br"),
            (2, "1448", "48981-x", "237", "individual", "123.456.789-10", "support@magalu.com.br"),
            (3, "", "48981-0", "237", "business", "12345678000199", "support@magalu.com.br"),
            (4, "1448", "48981-0", "237", "business", "123.456.789-10", "support@magalu"),
            (5, "1448", "48981-0", "237", None, "12345678000199", None),
        ],
        "seller_id long, bank_account_agency string, bank_account_account_number string, "
        "bank_account_bank_code string, information_sellertype string, social_number string, "
        "information_support_email string",
    )
    o = rows(SellerQualityTransformer().transform(df))
    assert o[1]["has_dq_issue"] is False and o[1]["dq_issue_count"] == 0
    assert o[2]["bank_data_valid"] is False
    assert o[3]["bank_data_valid"] is False and o[3]["document_type_mismatch"] is False
    assert o[4]["document_type_mismatch"] is True and o[4]["support_email_valid"] is False
    assert o[4]["dq_issue_count"] == 2
    assert o[5]["document_type_mismatch"] is None and o[5]["support_email_valid"] is False
