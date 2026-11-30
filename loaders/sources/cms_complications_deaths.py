"""CMS Complications and Deaths: 30-day death rates and patient safety indicators, one row per hospital and measure.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "complications_and_deaths"
edition, load = dataset("ynj2-r877", TABLE, required=["facility_id", "measure_id", "measure_name", "compared_to_national", "denominator", "score", "lower_estimate", "higher_estimate", "start_date", "end_date"], minimum_rows=70000)
