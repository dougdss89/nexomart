"""Fixed JSON schemas for the person silver jobs.

ParseJsonTransformer can infer a schema from the data, but it does that by collecting every row of
the column into one string, which does not survive the full person.customer volume (OOM). These DDLs
replace the inference; keys are alphabetical, like schema_of_json returns them, so the flattened
column order stays the same.

Source of truth: dbapi/api/schemas/person/person_customer.py (CustomerDemographics).
Money fields are STRING on purpose: the seeder emits them as JSON numbers in most rows and as
strings in ~1.4% (chaos), and NormalizeToDecimal casts them afterwards. Spark reads a JSON number
into a STRING field as its text. Keys not listed here are dropped by from_json; the original text
is still kept in demographics_raw.
"""

CUSTOMER_DEMOGRAPHICS_DDL = (
    "STRUCT<"
    "address: STRUCT<"
    "address_info: STRING, address_line: STRING, city: STRING, country: STRING, "
    "country_region: STRING, postal_code: STRING, province_name: STRING, "
    "state_name: STRING, street_number: STRING>, "
    "marketing_consent: STRUCT<email: BOOLEAN, sms: BOOLEAN>, "
    "metrics: STRUCT<"
    "count_orders: BIGINT, date_last_purchase: STRING, date_of_first_purchase: STRING, "
    "lifetime_value_score: DOUBLE, maximum_year_income: STRING, minimum_year_income: STRING, "
    "total_purchased: STRING>, "
    "social: STRUCT<"
    "buying_contact: STRUCT<name: STRING, phone_number: STRING, role: STRING>, "
    "company_name: STRING, gender: STRING, interests: ARRAY<STRING>, "
    "marital_status: STRING, occupation: STRING, tax_regime: STRING>"
    ">"
)
