"""CMS Timely and Effective Care: emergency department waits, sepsis care and other process measures, one row per hospital and measure.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "timely_and_effective_care"
edition, load = dataset("yv7e-xc69", TABLE, required=["facility_id", "condition", "measure_id", "measure_name", "score", "sample", "start_date", "end_date"], minimum_rows=120000)
