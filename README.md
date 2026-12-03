# US hospitals

A [Lightdash](https://www.lightdash.com) demo project built on real, public data about US hospitals from the Centers for Medicare & Medicaid Services (CMS), kept entirely as code: loaders, a dbt project, and the charts, dashboards and custom chart types that sit on top.

It shows the cut Medicare makes to each hospital's payments for excess readmissions, every fiscal year from 2019 to 2027, the six conditions behind it, and how each hospital scores on 34 quality measures: readmissions, deaths, safety, the emergency department, the patient survey and spending. A second, older part covers what hospitals and doctors charged Medicare.

See it live: <demo project link, added when live>

## Data sources

The repo contains code, not data: the loaders download each CMS file, and the charges models read Google's BigQuery public dataset in place. `sources.yml` lists every loaded source with its licence and the attribution lines that the "About the data" dashboard shows.

- [Hospital Readmissions Reduction Program supplemental data files](https://www.cms.gov/medicare/payment/prospective-payment-systems/acute-inpatient-pps/hospital-readmissions-reduction-program-hrrp), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Hospital Readmissions Reduction Program supplemental data files, fiscal years 2019 to 2027.
- [Hospital General Information](https://data.cms.gov/provider-data/dataset/xubh-q36u), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Hospital General Information.
- [Hospital Readmissions Reduction Program](https://data.cms.gov/provider-data/dataset/9n3s-kdb3), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Hospital Readmissions Reduction Program.
- [Unplanned Hospital Visits](https://data.cms.gov/provider-data/dataset/632h-zaca), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Unplanned Hospital Visits.
- [Complications and Deaths](https://data.cms.gov/provider-data/dataset/ynj2-r877), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Complications and Deaths.
- [Timely and Effective Care](https://data.cms.gov/provider-data/dataset/yv7e-xc69), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Timely and Effective Care.
- [Patient survey (HCAHPS)](https://data.cms.gov/provider-data/dataset/dgck-syfz), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Patient survey (HCAHPS).
- [Medicare Spending Per Beneficiary](https://data.cms.gov/provider-data/dataset/rrqw-56er), Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services, Provider Data Catalog, Medicare Spending Per Beneficiary.
- Medicare inpatient, outpatient and physician charges: the `bigquery-public-data.cms_medicare` public dataset on BigQuery, from Centers for Medicare & Medicaid Services (CMS). Licence: Public domain (work of the US federal government).
  Attribution: Source: Centers for Medicare & Medicaid Services.

If you publish charts or screenshots made from this project, keep these attribution lines with them.

The project is one dbt project with two parts:

| Part | What it covers | Where the data comes from | Models |
|---|---|---|---|
| Charges | What hospitals and doctors charged Medicare and what Medicare paid: inpatient and outpatient charges for 2011 to 2015, and physicians and services for 2012 to 2015 | The `bigquery-public-data.cms_medicare` dataset, read in place | `models/staging`, `models/prod` |
| Readmissions | The cut Medicare makes to each hospital's payments for excess readmissions, every fiscal year from 2019 to 2027, the six conditions behind it, and how each hospital scores on 34 quality measures (readmissions, deaths, safety, the emergency department, the patient survey and spending) | Files loaded from CMS by the loaders in `loaders/` | `models/readmissions` |

## Run it on your own Lightdash

These steps set up the readmissions part, which is what the dashboards use.

You need:

- A Lightdash instance, Lightdash Cloud or [self-hosted](https://docs.lightdash.com/self-host/self-host-lightdash)
- A Google Cloud project with BigQuery, and the [Google Cloud CLI](https://cloud.google.com/sdk/docs/install)
- [`uv`](https://docs.astral.sh/uv/) and Node 24

Point the project at your own Google Cloud project, create the raw dataset the loaders write to, then install:

```bash
export GCP_PROJECT=<your-gcp-project>
bq mk --location=US "$GCP_PROJECT:lightdash_demo_hospitals_raw"
make install   # Python deps, dbt packages and the Lightdash CLI
make auth      # sign in to Google Cloud
```

Load the data and build the models. `make build` uses the `dev` target in `profiles/profiles.yml`, which signs in with your own Google account (OAuth) and writes to `lightdash_demo_hospitals_dev`.

```bash
make test                                    # loader unit tests
make load                                    # load every source that has a new edition
make load SOURCE=cms_readmission_penalties   # load one source
make load FORCE=1                            # reload even if the edition is unchanged
make build                                   # dbt seed, run and test (readmissions models only)
```

Create a Lightdash project from the dbt project, then upload the content:

```bash
lightdash login <your-lightdash-url>   # opens a browser; add --token <personal access token> to skip it
lightdash deploy --create "US hospitals" --project-dir . --profiles-dir profiles --select tag:lightdash
export LIGHTDASH_PROJECT=<uuid of the project you just created>
lightdash upload --chart-types-only --allow-custom-dependencies --project "$LIGHTDASH_PROJECT" -p ./lightdash
make upload    # charts and dashboards
```

Before `make upload`, change the email in `lightdash/spaces/us-hospitals.space.yml` to your own Lightdash user, or remove the `users` entry. After that, `make deploy` and `make upload` redeploy your changes. Run `make` to list every command.

`DBT_TARGET=ci` switches to the `ci` target, which uses a service account key (`GOOGLE_APPLICATION_CREDENTIALS`) and the `lightdash_demo_hospitals` dataset. That is what the weekly GitHub Action (`.github/workflows/readmissions-refresh.yml`) uses: it reloads any source with a new edition, rebuilds the models and redeploys. It needs the repo secrets `GCP_SERVICE_ACCOUNT_KEY`, `LIGHTDASH_API_KEY`, `LIGHTDASH_URL` and `LIGHTDASH_READMISSIONS_PROJECT_UUID`.

## Charges

Views over the BigQuery public dataset, with nothing to load. The models tagged `prod` are the ones shown in Lightdash: `hospitals`, `physicians_and_services`, `inpatient_charges` and `outpatient_charges`. The workflows `lightdash-compile`, `lightdash-validate`, `start-preview` and `close-preview` run against the Lightdash project named in the repo's secrets (`LIGHTDASH_URL`, `LIGHTDASH_API_KEY`, `LIGHTDASH_PROJECT`, plus `GOOGLE_APPLICATION_CREDENTIALS` and `DBT_PROFILES`). They run on pushes to branches in this repo and on pull requests from them, not on pull requests from forks.

## Where the data goes

| Dataset | Contents |
|---|---|
| `lightdash_demo_hospitals_raw` | One table per CMS file, plus `_load_log` |
| `lightdash_demo_hospitals`, `_stg` | Models Lightdash reads and the staging views under them (the `ci` target) |
| `lightdash_demo_hospitals_dev`, `_dev_stg` | The same from a local `make build` |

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

The last seven come from the CMS Provider Data Catalog and share one loader, `loaders/sources/cms_provider_data.py`. Their raw tables keep every column as text, because CMS writes "Not Available" and footnote codes into number columns.

## Readmissions: models

These live in `models/readmissions`.

| Model | Grain |
|---|---|
| `fct_readmission_penalties` | Hospital and fiscal year, 2019 on |
| `fct_readmission_conditions` | Hospital, fiscal year and condition |
| `fct_hospital_measures` | Hospital and quality measure, for the 34 measures in `seeds/measure_catalogue.csv` |
| `dim_hospitals` | Hospital |
| `data_sources` | Raw table, with licence and last load |

To show another Care Compare measure, add a row to `measure_catalogue.csv` with a plain name, a group, a unit and whether lower or higher is better.

## Readmissions: content

Three dashboards in the "US Hospitals" space: Readmission penalties, Compare a hospital, and About the data. The chart and dashboard files in `lightdash/charts` and `lightdash/dashboards` are written by `lightdash/build_content.py` (`uv run python lightdash/build_content.py`), so change the script, not the files. `make upload` needs Node 24. The two custom chart types in `lightdash/chart-types` are uploaded with `lightdash upload --chart-types-only --allow-custom-dependencies`; charts pin version 1 of each. Leave the `vite` pin in `customizable-cartesian-chart` alone: Lightdash builds chart types with its own pin and checks the lock file against it, so a lock file made for another version does not build.

## Readmissions: data notes

- The penalty is worked out as one minus the payment adjustment factor. The workbooks have a "payment reduction percentage" column from 2022, but its unit changes from year to year, so it is not used.
- The data has no dollar amounts. A hospital's loss in dollars depends on its Medicare inpatient payments, which CMS does not publish in these files.
- Pneumonia was left out of fiscal year 2023, and the first half of 2020 is missing from the measurement windows that include it, because of COVID-19. Penalties fell that year.
- Hospitals that have closed or merged are in the earlier penalty years but not on Care Compare today. They show as "Hospital 123456 (no longer listed)", with the state read from the hospital number.
- The overall star rating on every penalty year's row is today's rating, not the rating at the time.
- Averages in `fct_hospital_measures` count every hospital once, whatever its size. They are not the national rates CMS quotes.
- In the current Care Compare release CMS gives its "better, worse or no different" verdict only for the safety measures.
- Maryland hospitals, critical access hospitals, and children's, psychiatric and veterans' hospitals are not in the readmissions programme, so they have quality measures but no penalty.
- data.cms.gov answers 403 to a request with a browser User-Agent, and sends files compressed, so the download check compares bytes received, not bytes written.

## Not there yet

- The two parts are separate Lightdash projects. The charges models and the readmissions models both have a hospital table (`hospitals` and `dim_hospitals`) keyed on the same Medicare hospital number, so they could be joined and shown in one project.
- The charges data stops in 2015, because that is where the BigQuery public dataset stops.
- No AI agent.
- No freshness checks.

## Licence

The code in this repo is released under the [MIT licence](LICENSE.md). The data belongs to CMS and is in the public domain.
