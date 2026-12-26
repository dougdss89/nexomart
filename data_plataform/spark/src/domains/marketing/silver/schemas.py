"""Fixed JSON schemas for the marketing silver jobs.

ParseJsonTransformer can infer a schema from the data, but it does that by collecting every row of
the column into one string. This DDL replaces the inference; keys are alphabetical, like
schema_of_json returns them, so the flattened column order stays the same.

Source of truth: dbapi/api/schemas/marketing/marketing_ads.py (MarketingCreativeData, MediaAsset),
checked against marketing.advertise (461,469 rows, 2026-12-24): the four text keys are present in
every row and media_assets is always an array. Inside an asset only url is always present; the
other four keys are null or absent (duration_seconds is 30 on the ~1.7k video assets, file_size_mb,
width and height are always null today). Keys not listed here are dropped by from_json; the
original text is still kept in creative_data_raw.
"""

MARKETING_CREATIVE_SCHEMA = (
    "STRUCT<"
    "description: STRING, final_url: STRING, headline: STRING, "
    "media_assets: ARRAY<STRUCT<"
    "duration_seconds: BIGINT, file_size_mb: DOUBLE, height: BIGINT, url: STRING, width: BIGINT>>, "
    "media_type: STRING"
    ">"
)

MARKETING_DAILYPERFORMANCE_SCHEMA = (
    "STRUCT<"
    "adds_to_cart: BIGINT, app_installs: BIGINT, checkouts_initiated: BIGINT, clicks_all: BIGINT, "
    "comments: BIGINT, frequency: DOUBLE, leads: BIGINT, likes: BIGINT, "
    "quality_score: BIGINT, reach: BIGINT, saves: BIGINT, search_impression_share: DOUBLE, "
    "search_lost_is_budget: DOUBLE, search_lost_is_rank: DOUBLE, shares: BIGINT, "
    "video_views: BIGINT, video_views_100: BIGINT, video_views_25: BIGINT, "
    "video_views_50: BIGINT, video_views_75: BIGINT"
    ">"
)

# Source of truth: dbapi/api/schemas/marketing/marketing_campaign.py (CampaignSettings), checked
# against marketing.marketingcampaign (93,014 rows, 2026-12-24).
# - target_cpa and target_roas are STRING: the seeder dumps the Decimals with model_dump(mode="json"),
#   so they land as JSON strings ("53.44") and are cast later by NormalizeToDecimal. Both are null
#   in ~90% / ~95% of the rows.
# - language_targeting, placement_inclusions and promoted_product_categories are always empty arrays
#   today and ad_schedule is always null; they stay in the DDL because the pydantic model defines
#   them. The arrays stay array columns after the flatten.
MARKETING_MKTSETTINGS_SCHEMA = (
    "STRUCT<"
    "ad_schedule: STRING, bidding_strategy: STRING, conversion_goal: STRING, "
    "device_targeting: ARRAY<STRING>, is_dynamic_creative: BOOLEAN, "
    "language_targeting: ARRAY<STRING>, location_targeting: ARRAY<STRING>, objective: STRING, "
    "placement_inclusions: ARRAY<STRING>, promoted_product_categories: ARRAY<STRING>, "
    "target_audience: STRING, target_cpa: STRING, target_roas: STRING"
    ">"
)

# Source of truth: dbapi/api/schemas/marketing/marketing_adgroup.py (MarketingTargetCriteria), checked
# against marketing.marketingadgroup (233,180 rows, 2026-12-24).
# - geo_location and age_range are nested structs: after the flatten they become geo_location_include,
#   geo_location_exclude, age_range_min_age and age_range_max_age (deeper levels get the parent prefix).
# - ~2% of the rows (5,090) have targeting_criteria = {} (chaos), so every key is null there; ~2% more
#   have an inverted age range (max_age < min_age), kept as-is for the silver quality checks.
# - interests and keywords hold only strings today; remarketing_list_ids is always an empty array.
MARKETING_ADGROUP_TARGETING_SCHEMA = (
    "STRUCT<"
    "age_range: STRUCT<max_age: BIGINT, min_age: BIGINT>, "
    "device_types: ARRAY<STRING>, "
    "geo_location: STRUCT<exclude: ARRAY<STRING>, include: ARRAY<STRING>>, "
    "interests: ARRAY<STRING>, keywords: ARRAY<STRING>, remarketing_list_ids: ARRAY<STRING>"
    ">"
)
