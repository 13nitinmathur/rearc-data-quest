# Rearc Data Quest — Databricks

An end-to-end data engineering project that retrieves BLS productivity time-series files and US population data, lands the original files in Unity Catalog, and produces validated analytical datasets using Lakeflow Spark Declarative Pipelines.

## Architecture

```mermaid
flowchart TD
    A[BLS productivity directory] --> C[02_source_landing]
    B[Data USA population API] --> C
    C --> D[Unity Catalog Volume]
    C --> E[ingestion_config]
    D --> F[Bronze: raw_file_versions]
    F --> G[Bronze: active_files]
    E --> G
    G --> H[Silver: bls_observations_parsed]
    H --> I[Silver: bls_observations]
    G --> J[Silver: bls_series]
    G --> K[Silver: us_population]
    K --> L[Gold: population_statistics]
    I --> M[Gold: best_year_by_series]
    J --> M
    I --> N[Gold: quarterly_value_population]
    K --> N
```

The landing notebook handles source synchronization. The pipeline uses Auto Loader to capture raw files, the ingestion control table to select active versions, and data quality expectations to validate the transformations. Gold tables are implemented in Spark SQL, with equivalent PySpark DataFrame implementations included in the pipeline notebook.

## Repository layout

| Path | Purpose |
|---|---|
| notebooks/00_onetime_setup.ipynb | Initial Unity Catalog schemas, Volume and control-table setup |
| notebooks/01_helper_functions.ipynb | Reusable source discovery, comparison, download, deletion and metadata functions |
| notebooks/02_source_landing.ipynb | BLS synchronization and population JSON download |
| notebooks/03_bls_datapipeline.ipynb | Bronze, Silver and Gold declarative definitions; alternative PySpark implementations |
| resources/rearc_pipeline.yml | Pipeline deployment configuration |
| resources/rearc_job.yml | Job orchestration, dependency and schedule |
| databricks.yml | Declarative Automation Bundle configuration |
| PROCESS.md | Technical decisions, trade-offs, AI usage and retrospective |
| screenshots/ | Evidence of actual workspace execution and results |

## Prerequisites

- A Databricks workspace with Unity Catalog, Lakeflow Spark Declarative Pipelines, Lakeflow Jobs and serverless compute. The assignment was developed against Free Edition.
- Permissions to create/use the catalog, schemas, managed Volume and pipeline tables.
- Outbound access from the landing notebook to the source endpoints.
- A current Databricks CLI and an authenticated workspace profile for bundle deployment.
- Python dependencies used by the landing notebook, including requests and beautifulsoup4. If not available in the selected serverless environment, add them to its dependencies.
- A valid contact email for the BLS HTTP User-Agent.

Public data sources:

- BLS productivity directory: https://download.bls.gov/pub/time.series/pr/
- BLS source documentation: https://download.bls.gov/pub/time.series/pr/pr.txt
- BLS data access policy: https://www.bls.gov/bls/pss.htm
- Data USA population endpoint: https://honolulu-api.datausa.io/tesseract/data.jsonrecords?cube=acs_yg_total_population_1&drilldowns=Year%2CNation&locale=en&measures=Population
- Data USA API documentation: https://datausa.io/about/api/

## Initial setup (once per workspace)

1. Create the `rearc_quest` catalog if it does not exist, or ask the workspace administrator to create it. The notebooks use this catalog name consistently.
2. Import the setup notebook to the workspace and run `00_onetime_setup` as a normal notebook. It creates the landing, Bronze, Silver, Gold and control schemas, the managed Volume, and `ingestion_config`.
3. The raw files are landed under:
   - `/Volumes/rearc_quest/rearc_landing/source_files/bls/`
   - `/Volumes/rearc_quest/rearc_landing/source_files/population/`
4. Keep the helper and landing notebooks in the same directory for the relative `%run ./01_helper_functions` reference.

The setup notebook is not a recurring job task. Do not drop schemas or reset the pipeline to perform a normal rerun.

## Deploy with Declarative Automation Bundles

Run the following from the repository root in PowerShell. Substitute the actual workspace base URL and a valid contact email; do not commit either credentials or a personal email into version-controlled source.

```powershell
winget install --id Databricks.DatabricksCLI -e
databricks version
databricks auth login --host "https://YOUR-WORKSPACE-URL" --profile rearc
databricks current-user me --profile rearc
$env:BUNDLE_VAR_contact_email = "YOUR_EMAIL_ADDRESS"
databricks bundle validate -t assignment --profile rearc
```

If the job and pipeline already exist, pause their independent schedules, ensure no updates are running, and bind both resources to avoid duplicate writers:

```powershell
databricks bundle deployment bind rearc_pipeline "YOUR_PIPELINE_ID" -t assignment --profile rearc
databricks bundle deployment bind rearc_job "YOUR_JOB_ID" -t assignment --profile rearc
```

Skip those binding commands only for a new workspace where these resources do not already exist. Review the resource IDs and confirmation prompts before binding.

Deploy the bundle and start a test run:

```powershell
databricks bundle deploy -t assignment --profile rearc
databricks bundle summary -t assignment --profile rearc
databricks bundle run rearc_job -t assignment --profile rearc
```

Confirm that the job uses the intended pipeline and that both tasks succeed. The job schedule is initially paused; enable it only after validation. The proposed schedule is daily at 07:00 America/Chicago. The job limits concurrency to one and refreshes the pipeline without a full reset.

For a manual run without the CLI, run notebook 02 with its `contact_email` widget populated, then trigger the existing ETL pipeline. Do not run notebook 03 using ordinary notebook Run All.

## Gold outputs and validation

The three outputs are:

| Gold dataset | Analytical output |
|---|---|
| rearc_quest.rearc_gold.population_statistics | Six-year population mean and population standard deviation (2013–2018) |
| rearc_quest.rearc_gold.best_year_by_series | Best year and summed quarterly values, with series title and quarter coverage |
| rearc_quest.rearc_gold.quarterly_value_population | All Q01 values for PRS30006032, with annual population where available |

```sql
SELECT * FROM rearc_quest.rearc_gold.population_statistics;

SELECT * FROM rearc_quest.rearc_gold.best_year_by_series
ORDER BY series_id;

SELECT * FROM rearc_quest.rearc_gold.quarterly_value_population
ORDER BY year;
```

As a reference check, the six population values previously retrieved for 2013–2018 yield a mean of 322,069,808.00 and a population standard deviation of 3,796,119.94. These are reference results, not hardcoded inputs; use the actual landed data to verify the final execution.

Run each documented PySpark alternative separately against the Silver tables, then compare it against the published Gold result using `exceptAll` in both directions. Confirm that there are no duplicate observation business keys or Gold series IDs, and that the Q3 Gold row count equals the filtered Silver row count. A missing population in Q3 is allowed.

## Operational notes

- Rerun notebook 02 without deleting anything to verify unchanged source files are skipped.
- Changes and deletions require controlled testing; use a separate test target or mocked listing with test files rather than removing live input to demonstrate a source change.
- Review failed notebook downloads, the ingestion control table, and pipeline expectation failures before retrying. A failed landing task must stop downstream refresh.
- Do not use full refresh for routine operation: preserve Auto Loader checkpoint state and captured file history.
- The repository should contain actual run screenshots with credentials and sensitive details removed. Use a private, shareable repository for the submission.

See [PROCESS.md](PROCESS.md) for design rationale, known limitations and validation status.
