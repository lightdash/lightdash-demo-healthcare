"""CMS Hospital General Information: one row per Medicare-registered hospital, with its type, owner and overall star rating.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "hospital_general_information"
edition, load = dataset("xubh-q36u", TABLE, required=["facility_id", "facility_name", "city_town", "state", "zip_code", "county_parish", "hospital_type", "hospital_ownership", "emergency_services", "hospital_overall_rating"], minimum_rows=4000)
