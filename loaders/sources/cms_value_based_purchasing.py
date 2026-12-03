"""CMS Hospital Value-Based Purchasing (VBP) Program, Total Performance Score: each hospital's score out of 100 on
outcomes, patient experience, safety and cost, which Medicare uses to hold back and pay out about 2% of its payments,
one row per hospital.

The Provider Data Catalog holds only the newest fiscal year. See `cms_provider_data` for how the file is found, loaded
and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "value_based_purchasing"
REQUIRED = ["fiscal_year", "facility_id", "weighted_normalized_clinical_outcomes_domain_score",
            "weighted_person_and_community_engagement_domain_score", "weighted_safety_domain_score",
            "weighted_efficiency_and_cost_reduction_domain_score", "total_performance_score"]
edition, load = dataset("ypbt-wvdk", TABLE, required=REQUIRED, minimum_rows=2200)
