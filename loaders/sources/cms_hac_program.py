"""CMS Hospital-Acquired Condition (HAC) Reduction Program: each hospital's patient safety and infection scores, and
whether Medicare cuts its payments by 1% for being among the worst quarter of hospitals, one row per hospital.

The Provider Data Catalog holds only the newest fiscal year. See `cms_provider_data` for how the file is found, loaded
and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "hac_reduction_program"
REQUIRED = ["facility_id", "fiscal_year", "psi_90_composite_value", "clabsi_sir", "cauti_sir", "ssi_sir", "cdi_sir",
            "mrsa_sir", "total_hac_score", "payment_reduction"]
edition, load = dataset("yq43-i98g", TABLE, required=REQUIRED, minimum_rows=2800)
