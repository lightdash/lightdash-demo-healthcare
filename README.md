# lightdash-demo-healthcare

A Lightdash demo project built on real, public data about US hospitals from the Centers for Medicare & Medicaid Services (CMS). It is one dbt project with two parts.

| Part | What it covers | Where the data comes from | Models |
|---|---|---|---|
| Charges | What hospitals and doctors charged Medicare and what Medicare paid: inpatient and outpatient charges for 2011 to 2015, and physicians and services for 2012 to 2015 | The `bigquery-public-data.cms_medicare` dataset, read in place | `models/staging`, `models/prod` |
| Readmissions | The cut Medicare makes to each hospital's payments for excess readmissions, every fiscal year from 2019 to 2027, the six conditions behind it, and how each hospital scores on 34 quality measures (readmissions, deaths, safety, the emergency department, the patient survey and spending) | Files loaded from CMS by the loaders in `loaders/` | `models/readmissions` |

Everything CMS publishes is in the public domain.

## Charges

Views over the BigQuery public dataset, with nothing to load. They are built in `lightdash-analytics.lightdash_demo_healthcare`. The models tagged `prod` are the ones shown in Lightdash: `hospitals`, `physicians_and_services`, `inpatient_charges` and `outpatient_charges`. The workflows `lightdash-compile`, `lightdash-validate`, `start-preview` and `close-preview` run against the Lightdash project named in the repo's secrets.

## Readmissions

"US Hospitals" on analytics.lightdash.cloud, project `adfffac7-5cb1-48fe-bda1-3520df5a581c`: https://analytics.lightdash.cloud/projects/adfffac7-5cb1-48fe-bda1-3520df5a581c/home. It connects to BigQuery as the service account `lightdash-demo-hospitals@lightdash-analytics.iam.gserviceaccount.com`, and shows the models tagged `lightdash`.

Loaders pull each CMS file and replace a raw table in BigQuery. `.github/workflows/readmissions-refresh.yml` runs every Monday: it reloads any source with a new edition, rebuilds the models and redeploys. dbt builds the models as tables. Charts and dashboards are kept as code in `lightdash/`. The layout follows `lightdash-demo-housing`.

## Readmissions: setup

You need `uv`, Node 24, the Google Cloud CLI and access to the `lightdash-analytics` BigQuery project.

```bash
make install
make auth
```

## Readmissions: commands

Run `make` to list everything. The common ones:

```bash
make test                                    # loader unit tests
make load                                    # load every source that has a new edition
make load SOURCE=cms_readmission_penalties   # load one source
make load FORCE=1                            # reload even if the edition is unchanged
make build                                   # dbt seed, run and test (readmissions models only)
make deploy                                  # deploy the semantic layer
make upload                                  # upload charts and dashboards
```

`make build` writes to the dev datasets. The live project reads the `ci` target, which needs the service account's key: `DBT_TARGET=ci GOOGLE_APPLICATION_CREDENTIALS=<key file> make build deploy`.

## Where the data goes

| Dataset | Contents |
|---|---|
| `lightdash-analytics.lightdash_demo_hospitals_raw` | One table per CMS file, plus `_load_log` |
| `lightdash-analytics.lightdash_demo_hospitals`, `_stg` | Models Lightdash reads and the staging views under them (the `ci` target) |
| `lightdash-analytics.lightdash_demo_hospitals_dev`, `_dev_stg` | The same from a local `make build` |

`sources.yml` lists every source with its publisher, licence and attribution lines.

## Readmissions: sources

| Source | What it holds |
|---|---|
| `cms_readmission_penalties` | The Hospital Readmissions Reduction Program supplemental data file for each fiscal year from 2019: every hospital's payment adjustment factor and its excess readmission ratio on six conditions. The only place the size of the penalty is published. A new year is picked up from that year's payment rule page without a code change |
| `cms_hospitals` | Hospital General Information: name, place, type, owner and overall star rating |
| `cms_readmissions_program` | Predicted and expected readmission rates for the programme year on Care Compare |
| `cms_unplanned_visits` | Readmission rates and days back in hospital |
| `cms_complications_deaths` | 30-day death rates and patient safety indicators |
| `cms_timely_care` | Emergency department waits, sepsis care and other process measures |
| `cms_patient_survey` | Patient survey (HCAHPS) answers |
| `cms_spending_per_patient` | Medicare spending per patient against the national median |
| `cms_hac_program` | Hospital-Acquired Condition Reduction Program: safety and infection scores and the 1% cut, newest fiscal year |
| `cms_value_based_purchasing` | Hospital Value-Based Purchasing Total Performance Score and its four parts, newest fiscal year |
| `cms_medicare_inpatient` | Medicare Inpatient Hospitals, by Provider and Service (`cms_inpatient_by_provider_service`, one row per year, hospital and DRG) and by Provider (`cms_inpatient_by_provider`, one row per year and hospital, all stays): Original Medicare stays at general (IPPS) hospitals, discharges and payments, each calendar year from 2013, from data.cms.gov (one CSV per year, about 40 MB each). Added 2026-12-03 at Josh's decision, beside the Charges half, which is untouched |

The last nine come from the CMS Provider Data Catalog and share one loader, `loaders/sources/cms_provider_data.py`. Their raw tables keep every column as text, because CMS writes "Not Available" and footnote codes into number columns.

County context, joined to hospitals on county FIPS code:

| Source | What it holds | Licence |
|---|---|---|
| `census_counties` | The 2020 county list, Connecticut's 2022 planning regions, ZIP code areas to counties, and Connecticut towns to planning regions | Public domain (Census Bureau) |
| `cdc_places` | CDC PLACES, the two newest county releases: about 40 adult health measures (COPD, heart disease, diabetes, smoking, depression, food insecurity and more), crude and age-adjusted | Public domain (CDC) |
| `census_saipe` | Small Area Income and Poverty Estimates, each year from 2014 | Public domain (Census Bureau) |
| `census_sahie` | Small Area Health Insurance Estimates for people under 65, each year from 2014 | Public domain (Census Bureau) |
| `usda_ers_county` | USDA ERS county files: unemployment (from the Bureau of Labor Statistics' Local Area Unemployment Statistics) each year from 2000, median household income, Rural-Urban Continuum Codes and adult education | Public domain (USDA) |
| `cms_geographic_variation` | Medicare Geographic Variation by county: Original Medicare spending, hospital stays, readmissions and emergency visits, each year from 2014 | Public domain (CMS) |
| `cms_clinicians` | Medicare-enrolled clinicians counted by ZIP code and specialty, from the Doctors and Clinicians national file (streamed, about 900 MB) | Public domain (CMS) |
| `chr_rankings` | County Health Rankings & Roadmaps analytic file, only the measures the federal sources above do not cover: life expectancy, premature, overdose and other deaths, preventable hospital stays, physicians, dentists and mental health providers per head, housing, environment and community | **Not open.** Its [terms](https://www.countyhealthrankings.org/terms-use) allow personal and non-profit use only without written consent. Josh decided on 2026-12-03 to include it. Cite as: University of Wisconsin Population Health Institute. County Health Rankings & Roadmaps. www.countyhealthrankings.org. |

The Census Bureau's API now asks for a key, so the Census loaders read the keyless bulk files on www2.census.gov. The Bureau of Labor Statistics refuses scripted downloads, so unemployment comes through USDA ERS, which republishes it.

## Readmissions: models

These live in `models/readmissions`.

| Model | Grain |
|---|---|
| `fct_readmission_penalties` | Hospital and fiscal year, 2019 on |
| `fct_readmission_conditions` | Hospital, fiscal year and condition |
| `fct_hospital_measures` | Hospital and quality measure, for the 34 measures in `seeds/measure_catalogue.csv` |
| `fct_hac_program` | Hospital and fiscal year, from the first load (CMS publishes only the newest year) |
| `fct_value_based_purchasing` | Hospital and fiscal year, from the first load |
| `fct_inpatient_hospital_years` | Hospital and calendar year, 2013 on: Medicare inpatient payments, and the readmission penalty in dollars (upper estimate) |
| `fct_inpatient_drgs` | Hospital, calendar year and DRG, 2013 on, with the programme condition each DRG is closest to |
| `dim_hospitals` | Hospital, with its county FIPS code |
| `dim_counties` | County (the hub the county tables join through) |
| `fct_county_health`, `fct_county_health_profile` | County and CDC PLACES measure; county, with 20 measures side by side |
| `fct_county_poverty`, `fct_county_insurance`, `fct_county_unemployment`, `fct_county_medicare` | County and year |
| `fct_county_clinicians` | County, with clinicians by group of specialty and per 100,000 people |
| `fct_county_rankings`, `fct_county_outcomes` | County and CHR&R measure; county, with deaths and access to care side by side |
| `data_sources` | Raw table, with licence and last load |

Readmission penalties joins the other two programmes, and the Medicare inpatient payments of the calendar year of the same number, in the semantic layer on `hospital_year_id` (hospital number and year), one-to-one, so any readmission chart can be cut by the hospital-acquired condition cut or the value-based purchasing score. It also joins the county tables, many-to-one, on the hospital's county FIPS code; the yearly ones join on their newest year only. `dim_counties` joins the same county tables one-to-one, for county-level charts.

Hospitals are placed in a county by `stg_hospital_counties`: the county name CMS lists is matched to the Census list within the state (5,371 of 5,435 hospitals); where it does not match, as with misspellings, the county holding most of the hospital's ZIP code is used (24); and hospitals in independent cities such as Baltimore, St. Louis and Richmond, which CMS often lists under the surrounding county, are placed in the city (40). Every hospital is placed. The test `tests/dbt/hospital_county_match_rate.sql` fails if fewer than 99.5% are placed, or fewer than 97% by name. `docs/data-roadmap.md` lists the open datasets that could join next.

To show another Care Compare measure, add a row to `measure_catalogue.csv` with a plain name, a group, a unit and whether lower or higher is better.

## Readmissions: content

Six dashboards in the "US Hospitals" space: Readmission penalties, Three quality programmes, Compare a hospital, Where patients come from, What penalties cost, and About the data. The chart and dashboard files in `lightdash/charts` and `lightdash/dashboards` are written by `lightdash/build_content.py` (`uv run python lightdash/build_content.py`), so change the script, not the files. `make upload` needs Node 24. The two custom chart types in `lightdash/chart-types` are uploaded with `lightdash upload --chart-types-only --allow-custom-dependencies`; charts pin version 1 of each. Leave the `vite` pin in `customizable-cartesian-chart` alone: Lightdash builds chart types with its own pin and checks the lock file against it, so a lock file made for another version does not build.

Around the dashboards:
- **Readmission penalties is the verified lead dashboard.** `build_content.py` sets `verified: true` on it, and the upload applies the badge.
- **`make upload` pins it to the project home page,** with two key charts, through `lightdash/pin_home.py`. Pinning isn't part of content as code, so the script calls the API and only pins what isn't pinned already.
- **The US Hospitals analyst** (Ask AI) is defined in `lightdash/ai-agents/us-hospitals-analyst.yml` and uploaded with the content. Its instructions cover the data, the joins and the caveats.
- **The Metrics Catalog groups metrics into five categories,** set in `lightdash.config.yml` and picked per model under `config.meta.spotlight`. Helper metrics and the long-format tables are hidden from the catalog but stay in Explore.

## Readmissions: data notes

- The penalty is worked out as one minus the payment adjustment factor. The workbooks have a "payment reduction percentage" column from 2022, but its unit changes from year to year, so it is not used.
- The penalty files have no dollar amounts. `fct_inpatient_hospital_years` estimates them: the hospital's Medicare inpatient payments in calendar year N times its penalty for fiscal year N. CMS applies the cut only to base operating DRG payments, leaving out outlier, teaching (IME), low-income (DSH) and capital payments that are in the payment files, and its fiscal year runs October to September, so the figure is an upper estimate (about $3.1bn across 2019 to 2024).
- The inpatient files leave out a hospital's DRGs with 10 or fewer stays, so `fct_inpatient_drgs` adds up to less than `fct_inpatient_hospital_years`, which counts every stay. They cover Original Medicare only, so stays fall as more people join Medicare Advantage.
- Pneumonia was left out of fiscal year 2023, and the first half of 2020 is missing from the measurement windows that include it, because of COVID-19. Penalties fell that year.
- Hospitals that have closed or merged are in the earlier penalty years but not on Care Compare today. They show as "Hospital 123456 (no longer listed)", with the state read from the hospital number.
- The overall star rating on every penalty year's row is today's rating, not the rating at the time.
- Averages in `fct_hospital_measures` count every hospital once, whatever its size. They are not the national rates CMS quotes.
- In the current Care Compare release CMS gives its "better, worse or no different" verdict only for the safety measures.
- The HAC and value-based purchasing files on the Provider Data Catalog hold only the newest fiscal year (2026 when added), so their history builds up one year at a time from the first load. Past years are in the archived Provider Data releases.
- About 120 hospitals scored for hospital-acquired conditions are not in the readmissions programme, most of them in Maryland. The joined charts start from readmission penalties, so they leave those hospitals out.
- Maryland hospitals, critical access hospitals, and children's, psychiatric and veterans' hospitals are not in the readmissions programme, so they have quality measures but no penalty.
- Connecticut replaced its eight counties with nine planning regions in 2022. CDC PLACES, SAIPE, SAHIE and Medicare Geographic Variation use the regions; USDA ERS and most CHR&R deaths and access measures still use the old counties. Hospitals carry both codes (`county_fips` and `county_fips_2022`, the latter found from the hospital's town) and each county table joins on the one its publisher uses. `dim_counties` lists both, so Connecticut appears twice there; `is_current_geography` is false for the old counties, every county-level chart filters on it, and the regions carry Connecticut's hospitals, so Connecticut counts once. Filter on it in any new county chart.
- CDC PLACES leaves out a state that collected too few survey answers in a year: Kentucky and Pennsylvania are missing from most measures in the 2025 release, so they come from the 2024 release (survey year 2022). `survey_year` says which.
- The ERS unemployment file runs a year behind SAIPE and SAHIE. CHR&R's figures cover earlier years than its release year (life expectancy is 2020 to 2022, for example).
- `fct_county_clinicians` counts a clinician in every ZIP code they list a practice address in, and only clinicians enrolled in Medicare. Its primary care rate agrees only loosely with CHR&R's (which comes from the AMA Masterfile), so the dashboard uses CHR&R's.
- Medicare Geographic Variation suppresses figures for small counties, and its county preventable stay (PQI) columns are all empty, so preventable stays come from CHR&R.
- data.cms.gov answers 403 to a request with a browser User-Agent, and sends files compressed, so the download check compares bytes received, not bytes written.

## Not there yet

- The two parts are separate Lightdash projects. The charges models and the readmissions models both have a hospital table (`hospitals` and `dim_hospitals`) keyed on the same Medicare hospital number, so they could be joined and shown in one project.
- The charges data stops in 2015, because that is where the BigQuery public dataset stops.
- No AI agent.
- No freshness checks.
