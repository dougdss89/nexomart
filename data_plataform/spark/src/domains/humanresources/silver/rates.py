"""Fixed FX table for humanresources.

Mirror of UNITS_PER_BRL in dbapi/api/samples/employee.py (local units per 1 BRL), which the
seeder and the 2026-12-11 salary migration used. Keep the two in sync.
"""

UNITS_PER_BRL = {
    "BRL": 1.0,
    "USD": 0.18,
    "EUR": 0.17,
    "AUD": 0.28,
    "CAD": 0.25,
    "JPY": 27.0,
    "CLP": 165.0,
    "COP": 760.0,
    "MXN": 3.3,
    "PEN": 0.68,
    "ARS": 180.0,
}

# What EmployeeCurrencyTransformer expects: BRL per 1 unit of the local currency.
BRL_PER_UNIT = {code: 1 / units for code, units in UNITS_PER_BRL.items()}
