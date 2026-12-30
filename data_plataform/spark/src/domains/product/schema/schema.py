# productdetails: nine keys are always present; the rest exist only in part of the rows
# (size follows the product type, the other three are injected at random by the seeder).
# warranty_months is STRING on purpose: it holds numbers and "Sem Garantia", and a type that
# does not match can null the whole struct in from_json.
PRODUCT_DETAILS_DDL = (
    "color STRING, brand STRING, material STRING, sku STRING, size STRING, "
    "list_price DOUBLE, price DOUBLE, tax DOUBLE, weight DOUBLE, "
    "dimensions STRUCT<height: DOUBLE, width: DOUBLE, depth: DOUBLE>, "
    "is_refurbished BOOLEAN, warranty_months STRING, voltage STRING"
)
