"""Contract between the seller seeder's chaos and the risk thresholds of the gold layer.

SellerRiskTransformer calls a seller 'high' risk when chargeback >= chargeback_high AND rating <=
rating_low. Those cut points are only right while apply_seller_chaos draws its toxic partners
beyond them. If the chaos ranges change, this test fails: revisit the thresholds (or the chaos)."""

import inspect
import random

import pytest

pytest.importorskip("pyspark")

from api.seeder.chaos import apply_seller_chaos  # noqa: E402

from spark.src.domains.person.rules.sellerrisk import SellerRiskTransformer  # noqa: E402

NORMAL_CHARGEBACK = 0.02
NORMAL_RATING = 4.5


def _thresholds():
    params = inspect.signature(SellerRiskTransformer.__init__).parameters
    return params["chargeback_high"].default, params["rating_low"].default


def _normal_batch(n):
    return [
        {
            "is_active": True,
            "demographics": {
                "metrics": {"chargeback_rate": NORMAL_CHARGEBACK, "average_rating": NORMAL_RATING},
                "bank_account": {"agency": "1448", "account_number": "48981-0"},
            },
        }
        for _ in range(n)
    ]


def _toxic_rows():
    random.seed(7)
    rows = apply_seller_chaos(_normal_batch(2000), chaos_rate=1.0)
    return [
        r
        for r in rows
        if r["demographics"]["metrics"]["chargeback_rate"] != NORMAL_CHARGEBACK
    ]


def test_chaos_generates_toxic_partners():
    assert len(_toxic_rows()) > 100


def test_every_toxic_partner_is_beyond_the_risk_thresholds():
    chargeback_high, rating_low = _thresholds()

    for row in _toxic_rows():
        metrics = row["demographics"]["metrics"]
        assert metrics["chargeback_rate"] >= chargeback_high
        assert metrics["average_rating"] <= rating_low


def test_normal_values_stay_clear_of_the_thresholds():
    """The normal profile the seeder draws (chargeback up to 0.05, rating from 3.5) must not reach
    them either; the numbers mirror the seeder and were checked against person.seller."""
    chargeback_high, rating_low = _thresholds()

    assert 0.05 < chargeback_high
    assert 3.5 > rating_low
