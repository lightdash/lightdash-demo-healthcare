"""CMS Hospital Readmissions Reduction Program: predicted and expected readmission rates for the six conditions the programme penalises, one row per hospital and condition, for the newest programme year on Care Compare.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "hrrp_measures"
edition, load = dataset("9n3s-kdb3", TABLE, required=["facility_id", "measure_name", "number_of_discharges", "excess_readmission_ratio", "predicted_readmission_rate", "expected_readmission_rate", "number_of_readmissions", "start_date", "end_date"], minimum_rows=15000)
