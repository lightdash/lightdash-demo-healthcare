# Readmissions half: data roadmap

Open datasets that could join the US Hospitals showcase, and what happened to each. Everything here keys on the CMS Certification Number (the six-digit hospital number, `facility_id`), the federal fiscal year, the state, or the county. Joins go in the Lightdash semantic layer: each fact table has a `primary_key` and each join a `relationship`.

## What is there now

- Readmission penalties for each hospital and fiscal year from 2019, and the six conditions behind them.
- Hospital General Information: place, type, owner, star rating.
- 34 Care Compare quality measures: readmissions, deaths, complications, emergency department, patient survey, spending per patient.
- Added in this change: the Hospital-Acquired Condition Reduction Program and the Hospital Value-Based Purchasing Total Performance Score, joined to readmission penalties on hospital and fiscal year, with a new dashboard, Three quality programmes, and a new tile on Compare a hospital.

## Candidates

| Dataset | Publisher, licence | Updated | Joins on | The story it adds | Verdict |
|---|---|---|---|---|---|
| [HAC Reduction Program](https://data.cms.gov/provider-data/dataset/yq43-i98g) | CMS, public domain | Yearly | Hospital, fiscal year | The second Medicare penalty: 1% for the worst quarter on infections and avoidable harm. 564 hospitals were cut by both programmes in fiscal year 2026 | Added |
| [Hospital VBP Total Performance Score](https://data.cms.gov/provider-data/dataset/ypbt-wvdk) | CMS, public domain | Yearly | Hospital, fiscal year | The carrot next to the sticks: a score out of 100 that moves 2% of payments | Added |
| [Hospital archived Provider Data](https://data.cms.gov/provider-data/archived-data/hospitals) | CMS, public domain | Each release, back to 2015 | Hospital, fiscal year | HAC and VBP history, so the new programmes get trends like readmissions has, and star ratings as they were each year instead of today's | Recommended next. Zip files per release with changing file names; a loader per programme reading the right file from each zip |
| [Healthcare Associated Infections](https://data.cms.gov/provider-data/dataset/77hc-ibv8) | CMS, public domain | Quarterly | Hospital, measure | Infection ratios with confidence intervals, newer than the HAC file | Recommended: add rows to `measure_catalogue.csv` and one more loader, same pattern as the others |
| [Census ACS 5-year, county](https://api.census.gov/data/2023/acs/acs5) | US Census Bureau, public domain | Yearly | County (FIPS) | Are penalised hospitals in poorer or older places? Median income, share over 65, uninsured rate | Recommended. Needs a county FIPS code on each hospital: Care Compare gives a county name, so a name match against the Census county list, with a guard on the match rate. Works without an API key at this volume |
| [Medicare Inpatient Hospitals by Provider and Service](https://data.cms.gov/provider-summary-by-type-of-service/medicare-inpatient-hospitals/medicare-inpatient-hospitals-by-provider-and-service) | CMS, public domain | Yearly, 2013 to 2023 | Hospital, year, DRG | Discharges and what Medicare paid per hospital: puts a dollar figure on each penalty and brings the Charges half up to date | Needs Josh: it overlaps the Charges half Jake and Tori built (that stops in 2015) |
| [Hospital Provider Cost Report](https://data.cms.gov/provider-compliance/cost-report/hospital-provider-cost-report) | CMS, public domain | Yearly | Hospital, fiscal year | Margins, beds, staff and uncompensated care: do penalties land on hospitals that can least afford them? | Recommended after the inpatient file. Large and messy; needs care with fiscal year ends |
| [AHRQ Social Determinants of Health database](https://www.ahrq.gov/sdoh/data-analytics/sdoh-data.html) | AHRQ, public domain | Yearly, lags 2 to 3 years | County, ZIP, tract | A wider set of place measures than ACS alone | Later; ACS covers the main story more simply |
| [County Health Rankings](https://www.countyhealthrankings.org/health-data/methodology-and-sources/data-documentation) | University of Wisconsin Population Health Institute | Yearly | County (FIPS) | Health of the population each hospital serves | Needs Josh: their terms allow reuse with attribution, but it is not a government work, so check it fits the showcase licence rule |
| Hospital price transparency files | Each hospital, no common licence | Varies | Hospital | Prices to private insurers | Not recommended: no single open file, sizes in the terabytes, and terms vary by hospital |

## Joining the Charges half

The Charges half (Jake Peterson and Tori Whaley) runs in its own Lightdash project from the BigQuery public `cms_medicare` dataset, keyed on the same hospital number (`provider_id`). A semantic-layer join between the halves only works inside one Lightdash project, so it needs the two projects merged or the Charges models deployed into US Hospitals. That is Josh's and Jake's call; nothing in this change touches the Charges half.
