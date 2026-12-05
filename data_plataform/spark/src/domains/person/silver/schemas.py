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


# Source of truth: dbapi/api/schemas/sales/sales_seller.py (SellerDemographics), checked against the
# keys actually present in person.seller (318,507 rows, 2026-12-05).
# - address is a one-element ARRAY of structs (FlattenTransformer only expands structs, so it stays
#   an array column after the flatten).
# - bank_name exists only in the ~78k older rows (the pydantic model drops it); street_number and
#   transfer_key only in the ~240k newer ones. transfer_key is always null today.
# - average_rating, chargeback_rate and total_gross_revenue arrive as JSON numbers in older rows and
#   as strings in newer ones, so they are STRING here and cast later by NormalizeToDecimal.
SELLER_DEMOGRAPHICS_DDL = (
    "STRUCT<"
    "address: ARRAY<STRUCT<"
    "address_line: STRING, address_type: STRING, city: STRING, country: STRING, "
    "postal_code: STRING, state_name: STRING, street_number: STRING>>, "
    "bank_account: STRUCT<"
    "account_number: STRING, account_type: STRING, agency: STRING, bank_code: STRING, "
    "bank_name: STRING, transfer_key: STRING>, "
    "information: STRUCT<sellertype: STRING, support_email: STRING, trading_name: STRING>, "
    "metrics: STRUCT<"
    "average_rating: STRING, chargeback_rate: STRING, count_orders: BIGINT, "
    "date_first_sale: STRING, date_last_sale: STRING, total_gross_revenue: STRING, "
    "total_items_sold: BIGINT>"
    ">"
)
