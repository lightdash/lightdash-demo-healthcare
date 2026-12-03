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

The last nine come from the CMS Provider Data Catalog and share one loader, `loaders/sources/cms_provider_data.py`. Their raw tables keep every column as text, because CMS writes "Not Available" and footnote codes into number columns.

## Readmissions: models

These live in `models/readmissions`.

| Model | Grain |
|---|---|
| `fct_readmission_penalties` | Hospital and fiscal year, 2019 on |
| `fct_readmission_conditions` | Hospital, fiscal year and condition |
| `fct_hospital_measures` | Hospital and quality measure, for the 34 measures in `seeds/measure_catalogue.csv` |
| `fct_hac_program` | Hospital and fiscal year, from the first load (CMS publishes only the newest year) |
| `fct_value_based_purchasing` | Hospital and fiscal year, from the first load |
| `dim_hospitals` | Hospital |
| `data_sources` | Raw table, with licence and last load |

Readmission penalties joins the other two programmes in the semantic layer on `hospital_year_id` (hospital number and fiscal year), one-to-one, so any readmission chart can be cut by the hospital-acquired condition cut or the value-based purchasing score. `docs/data-roadmap.md` lists the open datasets that could join next.

To show another Care Compare measure, add a row to `measure_catalogue.csv` with a plain name, a group, a unit and whether lower or higher is better.

## Readmissions: content

Four dashboards in the "US Hospitals" space: Readmission penalties, Three quality programmes, Compare a hospital, and About the data. The chart and dashboard files in `lightdash/charts` and `lightdash/dashboards` are written by `lightdash/build_content.py` (`uv run python lightdash/build_content.py`), so change the script, not the files. `make upload` needs Node 24. The two custom chart types in `lightdash/chart-types` are uploaded with `lightdash upload --chart-types-only --allow-custom-dependencies`; charts pin version 1 of each. Leave the `vite` pin in `customizable-cartesian-chart` alone: Lightdash builds chart types with its own pin and checks the lock file against it, so a lock file made for another version does not build.

## Readmissions: data notes

- The penalty is worked out as one minus the payment adjustment factor. The workbooks have a "payment reduction percentage" column from 2022, but its unit changes from year to year, so it is not used.
- The data has no dollar amounts. A hospital's loss in dollars depends on its Medicare inpatient payments, which CMS does not publish in these files.
- Pneumonia was left out of fiscal year 2023, and the first half of 2020 is missing from the measurement windows that include it, because of COVID-19. Penalties fell that year.
- Hospitals that have closed or merged are in the earlier penalty years but not on Care Compare today. They show as "Hospital 123456 (no longer listed)", with the state read from the hospital number.
- The overall star rating on every penalty year's row is today's rating, not the rating at the time.
- Averages in `fct_hospital_measures` count every hospital once, whatever its size. They are not the national rates CMS quotes.
- In the current Care Compare release CMS gives its "better, worse or no different" verdict only for the safety measures.
- The HAC and value-based purchasing files on the Provider Data Catalog hold only the newest fiscal year (2026 when added), so their history builds up one year at a time from the first load. Past years are in the archived Provider Data releases.
- About 120 hospitals scored for hospital-acquired conditions are not in the readmissions programme, most of them in Maryland. The joined charts start from readmission penalties, so they leave those hospitals out.
- Maryland hospitals, critical access hospitals, and children's, psychiatric and veterans' hospitals are not in the readmissions programme, so they have quality measures but no penalty.
- data.cms.gov answers 403 to a request with a browser User-Agent, and sends files compressed, so the download check compares bytes received, not bytes written.

## Not there yet

- The two parts are separate Lightdash projects. The charges models and the readmissions models both have a hospital table (`hospitals` and `dim_hospitals`) keyed on the same Medicare hospital number, so they could be joined and shown in one project.
- The charges data stops in 2015, because that is where the BigQuery public dataset stops.
- No AI agent.
- No freshness checks.
