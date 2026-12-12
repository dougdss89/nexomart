"""Fixed JSON schema for humanresources.employee.role_attributes.

Source of truth: generate_role_attributes() in the employee seeder, checked against the keys
actually present in the table (241,311 rows, 2026-12-10): 97% are '{}', the rest carry
annual_bonus_target_pct (JSON number) and managed_regions (array). approval_limit is emitted by an
unreachable seeder branch today. Numbers are STRING on purpose, like the seller DDL: from_json
reads a JSON number into a STRING field as its text and NormalizeToDecimal casts it afterwards.
Keys not listed here are dropped by from_json; the original text stays in role_attributes_raw.
"""

EMPLOYEE_ROLE_ATTRIBUTES_DDL = (
    "STRUCT<"
    "annual_bonus_target_pct: STRING, approval_limit: STRING, managed_regions: ARRAY<STRING>"
    ">"
)
