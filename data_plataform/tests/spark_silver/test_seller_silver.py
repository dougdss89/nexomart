"""person.seller silver: DDL vs source contract, and the bronze -> silver transformations run on a
local Spark session with small hand-built rows (no Delta, no MinIO)."""

import json
from decimal import Decimal

import pytest

pyspark = pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    ArrayType,
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from spark.src.domains.person.silver.schemas import SELLER_DEMOGRAPHICS_DDL  # noqa: E402
from spark.src.domains.person.silver.seller import build_seller_silver_transformer  # noqa: E402

# 2026-10-06 00:00:00 UTC, in epoch milliseconds (how bronze stores timestamps).
TS_OLD = 1_791_244_800_000
TS_NEW = TS_OLD + 86_400_000

BRONZE_SCHEMA = StructType(
    [
        StructField("seller_id", LongType()),
        StructField("seller_name", StringType()),
        StructField("last_name", StringType()),
        StructField("social_number", StringType()),
        StructField("opened_date", LongType()),
        StructField("commission_rate", StringType()),
        StructField("country_id", LongType()),
        StructField("demographics", StringType()),
        StructField("created_at", LongType()),
        StructField("updated_at", LongType()),
        StructField("is_active", BooleanType()),
        StructField("date_partition", StringType()),
    ]
)

# Shape of a current row (street_number and transfer_key present, no bank_name, numbers as strings).
NEW_DEMOGRAPHICS = {
    "address": [
        {
            "city": "Rio de Janeiro",
            "country": "Brasil",
            "state_name": "RJ",
            "postal_code": "30317-904",
            "address_line": "Rua Sete de Setembro",
            "address_type": "office",
            "street_number": "1035",
        }
    ],
    "metrics": {
        "count_orders": 3247,
        "average_rating": "4.3",
        "date_last_sale": "2026-10-06",
        "chargeback_rate": "0.0484",
        "date_first_sale": "2017-02-08",
        "total_items_sold": 8518,
        "total_gross_revenue": "91370.42",
    },
    "information": {
        "sellertype": "individual",
        "trading_name": "MAGALU",
        "support_email": "support@magalu.com.br",
    },
    "bank_account": {
        "agency": "1448",
        "bank_code": "237",
        "account_type": "checking",
        "transfer_key": None,
        "account_number": "48981-0",
    },
}

# Shape of an older row: bank_name present, no street_number/transfer_key, numbers as JSON numbers.
OLD_DEMOGRAPHICS = {
    "address": [
        {
            "city": "Curitiba",
            "country": "Brasil",
            "state_name": "PR",
            "postal_code": "80010-123",
            "address_line": "Av. Brasil",
            "address_type": "office",
        }
    ],
    "metrics": {
        "count_orders": 50,
        "average_rating": 4.5,
        "date_last_sale": "2026-09-01",
        "chargeback_rate": 0.01,
        "date_first_sale": "2020-01-10",
        "total_items_sold": 100,
        "total_gross_revenue": 12000.5,
    },
    "information": {
        "sellertype": "business",
        "trading_name": "KABUM",
        "support_email": "support@kabum.com.br",
    },
    "bank_account": {
        "agency": "0001",
        "bank_code": "001",
        "bank_name": "Banco do Brasil",
        "account_type": "checking",
        "account_number": "11111-1",
    },
}


def _row(seller_id, demographics, updated_at=TS_OLD, name="Magalu Oficial"):
    raw = (
        demographics
        if isinstance(demographics, str) or demographics is None
        else json.dumps(demographics)
    )
    return (
        seller_id,
        name,
        "Co. & Partners",
        "12345678000199",
        TS_OLD,
        "0.1234",
        1,
        raw,
        TS_OLD,
        updated_at,
        True,
        "2026-12-05",
    )


@pytest.fixture(scope="module")
def spark():
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .appName("test_seller_silver")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    except Exception as exc:  # no JVM / Spark not usable here
        pytest.skip(f"Spark session unavailable: {exc}")
    yield session
    session.stop()


def _silver(spark, rows):
    df = spark.createDataFrame(rows, BRONZE_SCHEMA)
    return build_seller_silver_transformer().transform(df)


def _by_id(df):
    return {r["seller_id"]: r.asDict() for r in df.collect()}


def test_ddl_covers_every_pydantic_key(spark):
    """Every key the API schema emits must exist in the DDL, or from_json would drop it."""
    sales_seller = pytest.importorskip("api.schemas.sales.sales_seller")
    ddl = StructType.fromDDL(SELLER_DEMOGRAPHICS_DDL)

    def names(struct):
        return set(struct.names)

    model = sales_seller.SellerDemographics
    assert names(ddl) == set(model.model_fields)

    address_struct = ddl["address"].dataType.elementType
    assert set(sales_seller.SellerAddress.model_fields) <= names(address_struct)
    assert set(sales_seller.SellerBankAccount.model_fields) <= names(ddl["bank_account"].dataType)
    assert set(sales_seller.SellerMetrics.model_fields) == names(ddl["metrics"].dataType)


def test_ddl_keeps_keys_the_pydantic_schema_drops(spark):
    """bank_name only exists in older rows (the model drops it); the DDL must still carry it."""
    ddl = StructType.fromDDL(SELLER_DEMOGRAPHICS_DDL)

    assert "bank_name" in ddl["bank_account"].dataType.names
    assert "street_number" in ddl["address"].dataType.elementType.names


def test_current_row_is_flattened_and_typed(spark):
    out = _by_id(_silver(spark, [_row(1, NEW_DEMOGRAPHICS)]))[1]

    assert out["information_sellertype"] == "individual"
    assert out["information_trading_name"] == "magalu"
    assert out["address_city"] == "rio de janeiro"
    assert out["address_street_number"] == "1035"
    assert out["address_address_line"] == "rua sete de setembro"
    assert out["address_address_type"] == "office"
    assert out["bank_account_agency"] == "1448"
    assert out["metrics_count_orders"] == 3247
    assert out["metrics_average_rating"] == Decimal("4.3000")
    assert out["metrics_chargeback_rate"] == Decimal("0.0484")
    assert out["metrics_total_gross_revenue"] == Decimal("91370.4200")
    assert out["commission_rate"] == Decimal("0.1234")


def test_columns_are_flat_and_typed(spark):
    df = _silver(spark, [_row(1, NEW_DEMOGRAPHICS)])
    types = {f.name: f.dataType for f in df.schema.fields}

    assert "demographics" not in types
    assert not any(isinstance(t, (ArrayType, StructType)) for t in types.values())
    assert isinstance(types["metrics_average_rating"], DecimalType)
    assert isinstance(types["opened_date"], TimestampType)
    assert isinstance(types["created_at"], TimestampType)
    assert types["_source_layer"] == StringType()


def test_missing_optional_keys_get_not_available(spark):
    out = _by_id(_silver(spark, [_row(1, NEW_DEMOGRAPHICS), _row(2, OLD_DEMOGRAPHICS)]))

    # current row: transfer_key is null, bank_name key absent
    assert out[1]["bank_account_transfer_key"] == "not available"
    assert out[1]["bank_account_bank_name"] == "not available"
    # older row: bank_name present, street_number and transfer_key absent
    assert out[2]["bank_account_bank_name"] == "banco do brasil"
    assert out[2]["address_street_number"] == "not available"
    assert out[2]["bank_account_transfer_key"] == "not available"


def test_json_numbers_and_strings_both_cast_to_decimal(spark):
    out = _by_id(_silver(spark, [_row(1, NEW_DEMOGRAPHICS), _row(2, OLD_DEMOGRAPHICS)]))

    assert out[2]["metrics_average_rating"] == Decimal("4.5000")
    assert out[2]["metrics_chargeback_rate"] == Decimal("0.0100")
    assert out[2]["metrics_total_gross_revenue"] == Decimal("12000.5000")


def test_keeps_only_the_latest_version_per_seller(spark):
    older = _row(1, NEW_DEMOGRAPHICS, updated_at=TS_OLD, name="Old Name")
    newer = _row(1, NEW_DEMOGRAPHICS, updated_at=TS_NEW, name="New Name")
    df = _silver(spark, [older, newer])

    assert df.count() == 1
    assert df.first()["seller_name"] == "new name"


def test_one_row_per_seller_after_exploding_address(spark):
    df = _silver(spark, [_row(1, NEW_DEMOGRAPHICS), _row(2, OLD_DEMOGRAPHICS)])

    assert df.count() == 2
    assert df.select("seller_id").distinct().count() == 2


def test_seller_without_address_is_kept(spark):
    no_address = {**NEW_DEMOGRAPHICS, "address": []}
    out = _by_id(_silver(spark, [_row(1, no_address)]))

    assert out[1]["address_city"] is None
    assert out[1]["information_sellertype"] == "individual"


def test_malformed_json_keeps_the_row_and_the_raw_text(spark):
    out = _by_id(_silver(spark, [_row(1, "{not json")]))[1]

    assert out["demographics_raw"] == "{not json"
    assert out["information_sellertype"] is None


def test_dirty_bank_chaos_values_pass_through_untouched(spark):
    """Chaos rows (empty agency, account_number ending in -X) are kept as-is for later cleaning."""
    dirty = json.loads(json.dumps(NEW_DEMOGRAPHICS))
    dirty["bank_account"]["agency"] = ""
    dirty["bank_account"]["account_number"] = "48981-X"
    out = _by_id(_silver(spark, [_row(1, dirty)]))[1]

    assert out["bank_account_agency"] == ""
    assert out["bank_account_account_number"] == "48981-x"


def test_no_bare_address_columns_leak(spark):
    """city/country/postal_code/state_name must come out prefixed (address_*), never bare."""
    columns = set(_silver(spark, [_row(1, NEW_DEMOGRAPHICS)]).columns)

    assert {
        "address_city",
        "address_country",
        "address_postal_code",
        "address_state_name",
    } <= columns
    assert not columns & {"city", "country", "postal_code", "state_name", "street_number"}


def test_audit_columns_are_stamped(spark):
    out = _silver(spark, [_row(1, NEW_DEMOGRAPHICS)]).first()

    assert out["_source_layer"] == "silver"
    assert out["_ingested_at"] is not None
