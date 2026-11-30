"""CMS Unplanned Hospital Visits: readmission rates and days back in hospital after discharge, one row per hospital and measure.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "unplanned_hospital_visits"
edition, load = dataset("632h-zaca", TABLE, required=["facility_id", "measure_id", "measure_name", "compared_to_national", "denominator", "score", "lower_estimate", "higher_estimate", "start_date", "end_date"], minimum_rows=50000)
