import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from spark.src.domains.person.rules.sellercountry import SellerCountryTransformer  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    try:
        session = (
            SparkSession.builder.master("local[1]")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    except Exception as exc:
        pytest.skip(f"Spark session unavailable: {exc}")
    yield session
    session.stop()


def _run(spark, sellers):
    countries = spark.createDataFrame(
        [(1, "brazil", "bra", "south america"), (11, "japan", "jpn", "asia")],
        "country_id long, country_name string, country_code string, countryregion string",
    )
    df = spark.createDataFrame(sellers, "seller_id long, country_id long, address_country string")
    out = SellerCountryTransformer(countries).transform(df)
    return {r["seller_id"]: r.asDict() for r in out.collect()}


def test_brazil_seller_with_portuguese_address_is_not_a_mismatch(spark):
    out = _run(spark, [(1, 1, "brasil")])

    assert out[1]["country_name"] == "brazil"
    assert out[1]["country_address_mismatch"] is False


def test_other_country_with_brasil_address_is_a_mismatch(spark):
    out = _run(spark, [(2, 11, "brasil")])

    assert out[2]["country_name"] == "japan"
    assert out[2]["country_code"] == "jpn"
    assert out[2]["country_address_mismatch"] is True


def test_unknown_country_id_keeps_the_seller_with_null_country(spark):
    out = _run(spark, [(3, 99, "brasil")])

    assert out[3]["country_name"] is None
    assert out[3]["country_address_mismatch"] is None


def test_null_address_country_gives_null_flag(spark):
    out = _run(spark, [(4, 1, None)])

    assert out[4]["country_address_mismatch"] is None


def test_join_does_not_repeat_sellers(spark):
    out = _run(spark, [(1, 1, "brasil"), (2, 11, "brasil")])

    assert len(out) == 2
