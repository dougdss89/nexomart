"""Generation rules for humanresources.employee.

Shared by the seeder, the mutator and migrate_employee_data.py, so rows that already exist and
rows loaded from now on follow the same rules. The gold enrichment rules depend on them.
"""

import random
import unicodedata
from datetime import date, timedelta
from decimal import Decimal

from faker import Faker

fake = Faker("pt_BR")

EARLIEST_HIRE_DATE = date(2020, 1, 1)
MIN_HIRE_AGE = 18
MAX_HIRE_AGE = 60
PLACEHOLDER_BIRTHDATE = date(1980, 1, 1)  # gold flags it as fake, so never draw it
TERMINATION_RATE = 0.075  # applied to staff only, which is ~95% of the headcount
OUT_OF_BAND_RATE = 0.05
BAD_CONTACT_RATE = 0.05  # rows with an invalid CPF or an invalid e-mail, on purpose

CEO_TITLE = "Chief Executive Officer (CEO)"

# Hierarchy levels: a lower number is higher up. Everything below STAFF manages people.
CEO, EXECUTIVE, MANAGER, COORDINATOR, STAFF = range(5)
LEVEL_WEIGHTS = {EXECUTIVE: 0.001, MANAGER: 0.02, COORDINATOR: 0.03, STAFF: 0.949}
# Which levels may manage each level, in order of preference.
MANAGER_LEVELS = {
    EXECUTIVE: ((CEO,),),
    MANAGER: ((EXECUTIVE,), (CEO,)),
    COORDINATOR: ((MANAGER,), (EXECUTIVE,), (CEO,)),
    STAFF: ((COORDINATOR, MANAGER), (EXECUTIVE,), (CEO,)),
}

SALES_TITLES = frozenset(
    {
        "Diretor(a) de Vendas",
        "Gerente de Vendas Nacionais",
        "Executivo(a) de Contas Sênior (Account Executive)",
        "SDR (Sales Development Representative)",
        "BDR (Business Development Representative)",
    }
)
PURCHASING_TITLES = frozenset(
    {"Comprador(a) Sênior (Procurement)", "Gerente de Logística e Supply Chain"}
)

CURRENCY_BY_COUNTRY_CODE = {
    "AR": "ARS",
    "AU": "AUD",
    "BR": "BRL",
    "CA": "CAD",
    "CL": "CLP",
    "CO": "COP",
    "DE": "EUR",
    "ES": "EUR",
    "FR": "EUR",
    "IT": "EUR",
    "JP": "JPY",
    "MX": "MXN",
    "PE": "PEN",
    "PT": "EUR",
    "US": "USD",
}

# Local-currency units per 1 BRL. Fixed on purpose: the 2026-12-11 salary migration used these.
UNITS_PER_BRL = {
    "BRL": "1",
    "USD": "0.18",
    "EUR": "0.17",
    "AUD": "0.28",
    "CAD": "0.25",
    "JPY": "27",
    "CLP": "165",
    "COP": "760",
    "MXN": "3.3",
    "PEN": "0.68",
    "ARS": "180",
}


def to_local(amount_brl: Decimal, currency: str) -> Decimal:
    """Job bands are in BRL; salaries are stored in the employee's local currency."""
    return (amount_brl * Decimal(UNITS_PER_BRL[currency])).quantize(Decimal("0.01"))


def job_level(title: str) -> int:
    if title == CEO_TITLE:
        return CEO
    if title.startswith(("Chief", "Diretor")):
        return EXECUTIVE
    if title.startswith("Gerente"):
        return MANAGER
    if title.startswith("Coordenador"):
        return COORDINATOR
    return STAFF


def titles_by_level(titles) -> dict[int, list[str]]:
    grouped: dict[int, list[str]] = {}
    for title in sorted(titles):
        grouped.setdefault(job_level(title), []).append(title)
    return grouped


def pick_title(grouped: dict[int, list[str]]) -> str:
    """Random title following the org pyramid. Never returns the CEO: there is only one."""
    levels = [level for level in LEVEL_WEIGHTS if level in grouped]
    level = random.choices(levels, weights=[LEVEL_WEIGHTS[lv] for lv in levels])[0]
    return random.choice(grouped[level])


def pick_manager(level: int, managers: dict[int, list[int]]) -> int | None:
    """employee_id of a manager above `level`; None only for the CEO (or an empty org)."""
    for candidates in MANAGER_LEVELS.get(level, ()):
        pool = [managers[lv] for lv in candidates if managers.get(lv)]
        if pool:
            chosen = random.choices(pool, weights=[len(ids) for ids in pool])[0]
            return random.choice(chosen)
    return None


def role_attributes(title: str) -> dict:
    """JSONB attributes of the role. Managers in sales cover two regions."""
    if title in SALES_TITLES:
        is_manager = job_level(title) < STAFF
        return {
            "annual_bonus_target_pct": round(random.uniform(5.0, 25.0), 2),
            "managed_regions": ["SP", "RJ"] if is_manager else ["SP"],
        }
    if title in PURCHASING_TITLES:
        return {"approval_limit": random.randint(10_000, 100_000)}
    return {}


def currency_for(country_code: str) -> str:
    # upper(): person.countryregion stores Mexico as "mx"
    return CURRENCY_BY_COUNTRY_CODE[country_code.strip().upper()]


def draw_salary(min_salary, max_salary) -> Decimal:
    """Inside the job role band, except ~5% of calls, which land below or above it."""
    low, high = float(min_salary), float(max_salary)
    if random.random() < OUT_OF_BAND_RATE:
        if random.random() < 0.5:
            value = low * random.uniform(0.70, 0.97)
        else:
            value = high * random.uniform(1.03, 1.30)
    else:
        value = random.uniform(low, high)
    return Decimal(f"{value:.2f}")


def draw_hire_date(today: date) -> date:
    return today - timedelta(days=random.randint(1, (today - EARLIEST_HIRE_DATE).days))


def draw_birthdate(hire_date: date) -> date:
    """At least MIN_HIRE_AGE full years old on the hire date."""
    youngest = int(MIN_HIRE_AGE * 365.25) + 2
    oldest = int(MAX_HIRE_AGE * 365.25)
    born = hire_date - timedelta(days=random.randint(youngest, oldest))
    return born - timedelta(days=1) if born == PLACEHOLDER_BIRTHDATE else born


def draw_enddate(level: int, hire_date: date, today: date) -> date | None:
    """Terminates a share of the staff. Managers stay, so nobody reports to someone who left."""
    if level != STAFF or random.random() >= TERMINATION_RATE:
        return None
    return hire_date + timedelta(days=random.randint(0, (today - hire_date).days))


def slug(value: str) -> str:
    """Lowercase ASCII letters/digits only: Faker's pt_BR names carry spaces and accents, which
    EmailStr (and any real login id) rejects."""
    ascii_value = unicodedata.normalize("NFKD", value).encode("ascii", "ignore").decode()
    return "".join(ch for ch in ascii_value.lower() if ch.isalnum())


def login_and_email(first_name: str, last_name: str) -> tuple[str, str]:
    domain = "@empresa.com"
    login = f"{slug(first_name)}.{slug(last_name)}"[: 50 - len(domain) - 1]  # varchar(50)
    return login, f"{login}{domain}"


def valid_cpf() -> str:
    """11 digits with correct check digits."""
    return "".join(ch for ch in fake.cpf() if ch.isdigit())


def corrupt_contact(cpf: str, email: str) -> tuple[str, str]:
    """With BAD_CONTACT_RATE probability, breaks either the CPF or the e-mail.

    Must run after Pydantic validation, which would reject these values.
    """
    if random.random() >= BAD_CONTACT_RATE:
        return cpf, email
    login = email.split("@")[0]
    if random.random() < 0.5:
        wrong_check_digit = cpf[:-1] + str((int(cpf[-1]) + 1) % 10)
        return random.choice(["00000000000", "11111111111", wrong_check_digit]), email
    return cpf, random.choice([f"{login}@empresa", "@empresa.com", f"{login}@@empresa.com"])
