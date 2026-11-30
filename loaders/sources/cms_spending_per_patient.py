"""CMS Medicare Spending Per Beneficiary: what Medicare spends on an episode of care at each hospital against the national median, one row per hospital.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "medicare_spending_per_patient"
edition, load = dataset("rrqw-56er", TABLE, required=["facility_id", "measure_id", "measure_name", "score", "start_date", "end_date"], minimum_rows=3500)
