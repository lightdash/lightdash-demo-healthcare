"""CMS patient survey (HCAHPS): what patients said about their stay, one row per hospital and survey answer.

See `cms_provider_data` for how the file is found, loaded and checked.
"""

from loaders.sources.cms_provider_data import dataset

TABLE = "patient_survey"
edition, load = dataset("dgck-syfz", TABLE, required=["facility_id", "hcahps_measure_id", "hcahps_question", "hcahps_answer_description", "patient_survey_star_rating", "hcahps_answer_percent", "hcahps_linear_mean_value", "number_of_completed_surveys", "survey_response_rate_percent", "start_date", "end_date"], minimum_rows=400000)
