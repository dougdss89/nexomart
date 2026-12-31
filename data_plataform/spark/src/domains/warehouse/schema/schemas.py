"""Fixed JSON schemas for the warehouse silver jobs.

ParseJsonTransformer can infer a schema from the data, but it does that by collecting every row of
the column into one string, which does not survive the full warehouse.transactionhistory (37M rows).
These DDLs replace the inference; keys are alphabetical, like schema_of_json returns them, so the
flattened column order stays the same.

Source of truth: dbapi/api/schemas/warehouse/, checked against the keys present in Postgres on
2026-12-31. Keys not listed here are dropped by from_json; the original text is still kept in
<column>_raw, and UnknownJsonKeysTransformer on that column lists what was dropped.
"""

# warehouse.warehouselocation.capabilities (LocationCapabilities), all 532,053 rows.
# - temperature_range is null in ~49% of the rows. It is a nested struct: after the flatten it
#   becomes temperature_range_max_temp and temperature_range_min_temp.
WAREHOUSE_CAPABILITIES_SCHEMA = (
    "STRUCT<"
    "aisle: STRING, bin: STRING, is_secure_area: BOOLEAN, shelf: STRING, "
    "temperature_range: STRUCT<max_temp: DOUBLE, min_temp: DOUBLE>, "
    "warehouse_type: STRING"
    ">"
)

# warehouse.warehouselocation.geo_location (GeoLocation), all 532,053 rows: the ten keys are always
# present. postal_code carries chaos ("INVALID_ZIP"), so it is a plain STRING.
WAREHOUSE_GEO_LOCATION_SCHEMA = (
    "STRUCT<"
    "address: STRING, address_line: STRING, city_id: BIGINT, city_name: STRING, "
    "country_id: BIGINT, country_name: STRING, postal_code: STRING, "
    "state_province_id: BIGINT, state_province_name: STRING, warehouse_number: STRING"
    ">"
)

# warehouse.productinventory.attributes (InventoryAttributes), all 1,455,319 rows.
# - lot_number and manufacturing_date are null in ~2.5% of the rows (36,016 each).
# - The dates are ISO text ("2026-11-28"), which from_json reads straight into DATE.
WAREHOUSE_INVENTORY_ATTRIBUTES_SCHEMA = (
    "STRUCT<expiration_date: DATE, lot_number: STRING, manufacturing_date: DATE>"
)

# warehouse.transactionhistory.traceability_info (TraceabilityInfo), checked on a sample of ~185k
# rows, not on the full table.
# - target_warehouselocation_id is null in ~35% of the rows; 99999 shows up in both location ids.
# - iot_sensor_data is a nested struct: after the flatten it becomes iot_sensor_data_device_id and
#   iot_sensor_data_temp_at_scan.
WAREHOUSE_TRACEABILITY_SCHEMA = (
    "STRUCT<"
    "iot_sensor_data: STRUCT<device_id: STRING, temp_at_scan: DOUBLE>, "
    "performed_by_user: STRING, quality_check_status: STRING, reason: STRING, "
    "source_warehouselocation_id: BIGINT, target_warehouselocation_id: BIGINT"
    ">"
)
