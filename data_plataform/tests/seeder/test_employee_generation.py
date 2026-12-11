"""Rules of the employee generator that the gold enrichment layer relies on."""

import random
from datetime import date
from decimal import Decimal

import pytest
from api.samples import employee as rules
from api.samples.job_roles import JOB_ROLES

TITLES = [title for title, _, _ in JOB_ROLES]
TODAY = date(2026, 12, 10)


@pytest.fixture(autouse=True)
def seeded():
    random.seed(7)
    rules.fake.seed_instance(7)


def _cpf_ok(cpf: str) -> bool:
    if len(cpf) != 11 or not cpf.isdigit() or len(set(cpf)) == 1:
        return False
    for size in (9, 10):
        total = sum(int(d) * w for d, w in zip(cpf[:size], range(size + 1, 1, -1), strict=True))
        if (total * 10 % 11) % 10 != int(cpf[size]):
            return False
    return True


def test_only_one_ceo_and_pyramid_shape():
    grouped = rules.titles_by_level(TITLES)
    picks = [rules.job_level(rules.pick_title(grouped)) for _ in range(20_000)]

    assert rules.CEO not in picks
    assert 0.92 < picks.count(rules.STAFF) / len(picks) < 0.97


def test_everyone_but_the_ceo_has_a_manager_above_them():
    managers = {
        rules.CEO: [1],
        rules.EXECUTIVE: [2],
        rules.MANAGER: [3],
        rules.COORDINATOR: [4],
    }
    level_of = {ids[0]: level for level, ids in managers.items()}

    assert rules.pick_manager(rules.CEO, managers) is None
    for level in (rules.EXECUTIVE, rules.MANAGER, rules.COORDINATOR, rules.STAFF):
        for _ in range(50):
            assert level_of[rules.pick_manager(level, managers)] < level
    assert rules.pick_manager(rules.STAFF, {rules.CEO: [1]}) == 1


def test_role_attributes_by_title():
    assert rules.role_attributes("Gerente de Vendas Nacionais")["managed_regions"] == ["SP", "RJ"]
    assert rules.role_attributes("SDR (Sales Development Representative)")["managed_regions"] == [
        "SP"
    ]
    assert rules.role_attributes("Comprador(a) Sênior (Procurement)")["approval_limit"] > 0
    assert rules.role_attributes("Copywriter") == {}
    assert rules.SALES_TITLES | rules.PURCHASING_TITLES <= set(TITLES)


def test_age_at_hire_is_at_least_18():
    hire = date(2024, 2, 29)
    for _ in range(5_000):
        born = rules.draw_birthdate(hire)
        age = hire.year - born.year - ((hire.month, hire.day) < (born.month, born.day))
        assert 18 <= age <= 60
        assert born != rules.PLACEHOLDER_BIRTHDATE


def test_terminations_are_staff_only_and_between_hire_and_today():
    hire = date(2023, 1, 1)
    ends = [rules.draw_enddate(rules.STAFF, hire, TODAY) for _ in range(20_000)]
    left = [e for e in ends if e]

    assert 0.05 < len(left) / len(ends) < 0.10
    assert all(hire <= e <= TODAY for e in left)
    assert all(rules.draw_enddate(rules.MANAGER, hire, TODAY) is None for _ in range(500))


def test_about_five_percent_of_salaries_leave_the_band():
    values = [rules.draw_salary(Decimal("4000"), Decimal("8000")) for _ in range(20_000)]
    outside = [v for v in values if not 4000 <= v <= 8000]

    assert 0.04 < len(outside) / len(values) < 0.06
    assert min(values) < 4000 and max(values) > 8000


def test_cpf_is_valid_and_about_five_percent_of_contacts_are_broken():
    broken = 0
    for _ in range(4_000):
        cpf = rules.valid_cpf()
        assert _cpf_ok(cpf)
        bad_cpf, email = rules.corrupt_contact(cpf, "ana.silva@empresa.com")
        if bad_cpf != cpf:
            assert not _cpf_ok(bad_cpf)
        broken += (bad_cpf, email) != (cpf, "ana.silva@empresa.com")

    assert 0.035 < broken / 4_000 < 0.065


def test_currency_follows_the_country():
    assert rules.currency_for("mx") == "MXN"
    assert rules.currency_for("PT") == "EUR"
    assert len(rules.CURRENCY_BY_COUNTRY_CODE) == 15
