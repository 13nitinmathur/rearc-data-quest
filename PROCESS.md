# PROCESS.md — Rearc Data Quest

## 1. Approach

I treated the exercise as a small client data engineering engagement rather than a one-time analysis. The intent was to build a solution that can be rerun safely, is understandable to another engineer, and makes data quality and deployment decisions explicit.

I separated source extraction from transformation and analytics so that each part has one responsibility. The four notebooks are:

| Notebook | Responsibility |
|---|---|
| 00_onetime_setup | Initialize schemas, a managed Volume and the ingestion control table |
| 01_helper_functions | Reuse discovery, comparison, download, metadata update and deletion functions |
| 02_source_landing | Synchronize the BLS directory and retrieve population JSON |
| 03_bls_datapipeline | Declaratively build Bronze, Silver and Gold datasets and document SQL/PySpark alternatives |

A Databricks Job runs source landing first, then refreshes the pipeline only if landing succeeds. The deployment configuration is defined using Declarative Automation Bundles.

## 2. Architecture and source synchronization

### Raw landing and metadata

All files discovered in the BLS source directory are landed in the `bls` subfolder of the managed Volume. File discovery is dynamic, using Python requests and BeautifulSoup to parse the directory listing. The ingestion code does not depend on a predefined list of source filenames. The population API response is stored as its original JSON bytes in the `population` subfolder of the same Volume. I chose one landing notebook for both sources, rather than a separate framework for a small JSON download.

The Delta control table `rearc_quest.rearc_control.ingestion_config` records one current state per source system and filename. Its metadata includes the source URL, size, source modification time, content hash, landing path, ingestion timestamp, status and run ID.

The BLS directory listing is compared with the last registered metadata to classify each file:

- New: download and register.
- Modified: download the updated file and register its new metadata.
- Unchanged: skip the file download.
- Deleted: remove the landed file and mark its metadata as DELETED, preserving the existing metadata for troubleshooting.

Successful HTTP responses are checked before processing a listing or download. Listing validation rejects an empty result or duplicate filenames before deletion processing. The BLS User-Agent contains contact information supplied through a notebook parameter, in line with the provider's access policy. Individual downloads are checked against the advertised file size. A SHA-256 hash is computed from the received bytes, and a temporary file is published to the final filename only after the download has completed.

The population API is queried on each run because its response is small. A content hash and the existing landed file are checked to avoid rewriting unchanged JSON. The same control table records the response under DATA_USA. This implements the API requirement without coupling network calls to the declarative transformation code.

The control table is updated using Delta MERGE on source_system and file_name. A failed source download causes the landing task to fail, and deletion processing occurs only after successful downloads. Job concurrency is limited to one to prevent overlapping synchronization runs. File writes and Delta metadata updates are separate operations and not a single atomic transaction; a production hardening plan is described below.

### Bronze: capture raw versions and select active data

The Bronze layer consists of:

- `raw_file_versions`: an Auto Loader streaming table reading binaryFile format from the Volume. Each row represents an ingested file version with its bytes, path, modification time, size, source system, filename and SHA-256 hash.
- `active_files`: a materialized view that matches the current active control record to a raw file version by source system, filename and content hash.

I used binaryFile rather than a single CSV or JSON reader because the same Volume contains several types of BLS files and the population JSON. This keeps Bronze faithful to the original files. The analytical files are parsed with their expected schema in Silver.

Because the landing notebook uses the same filename when a source changes, Auto Loader is configured with cloudFiles.allowOverwrites=true. It can ingest multiple versions of the same path and may reread the same bytes; Bronze therefore retains captured versions and deduplicates identical hashes before selecting active data. This does not guarantee capturing every intermediate source version. A deleted file is excluded from the active materialized view even if its historical Bronze record remains. A left join and fail-on-violation expectations detect a registered active version that is missing from Bronze or fails its size/hash checks.

This is a current-state analytical model backed by raw file history. The materialized views can recompute when sources change. I do not claim that every downstream refresh is strictly incremental; the priority for this small dataset is correct handling of replacements and deletions. A routine job refresh does not reset checkpoints.

### Silver: typed and validated data

- `bls_observations_parsed` validates BLS file headers and fields, trims whitespace, safely casts the year and value, and checks the business key within each source file.
- `bls_observations` retains one record per (series_id, year, period). It combines the active pr.data.* files and deduplicates overlapping Current/AllData observations. Current is prioritized when values conflict; filename ordering is a deterministic fallback. This is an explicit conflict-resolution assumption rather than a provider guarantee.
- `bls_series` parses pr.series and uses the provider's series_title column to give each series a human-readable label. Code fields are stored as strings so leading zeros are preserved, and base_year is retained as a string because the source can contain a hyphen.
- `us_population` parses the JSON data array with an explicit schema, validates national US records and year uniqueness, and converts valid whole-number population values from their source decimal representation to BIGINT.

I reviewed the BLS file documentation rather than assuming that the period code or series identifier was self-explanatory. Q01–Q04 are quarters and Q05 is an annual average. All raw source files are retained in the Volume, including mapping and documentation files not needed for the three analytical questions.

Expectations enforce required fields, a valid observation period, uniqueness, file integrity, and other checks relevant to the dataset. Invalid records fail the associated flow rather than being silently excluded. Population availability in Question 3 is a documented exception because the business requirement permits missing values.

### Gold: analytical results

I selected Spark SQL as the primary implementation because the questions can be expressed clearly using filters, aggregations, joins and window functions. The PySpark DataFrame API alternatives implement the same logic as ordinary reusable functions in the pipeline notebook. They are not additional pipeline datasets; they can be tested independently against the Silver data.

| Question | Dataset | Decision |
|---|---|---|
| Q1 | population_statistics | Include all six years from 2013 through 2018; use STDDEV_POP and round the output to two decimals |
| Q2 | best_year_by_series | Sum Q01–Q04 values for each series and year, rank descending by sum and ascending by year, then join series_title |
| Q3 | quarterly_value_population | Filter PRS30006032 and Q01, then LEFT JOIN annual population by year |

The standard deviation definition is not specified in the brief. I chose population standard deviation because the requested analysis describes the entire six-year interval rather than estimating from a sample of a broader interval. The Gold expectation checks that the six required years are present.

For Q2 I included incomplete years because the example includes years with only two quarters, and exposed the number of quarters used so readers can assess coverage. I excluded Q05 to avoid mixing annual averages into the quarterly sum. Ties are resolved in favor of the earlier year. Every series present in the observations is retained, including annual-only series for which a best quarterly year cannot be computed; those rows have null best year/sum, zero quarters and a NO_QUARTERS status. Missing series labels fail the Gold expectation rather than silently dropping series.

For Q3 I did not limit the result to 2013–2018. Those years apply only to Q1. A LEFT JOIN preserves the BLS observations even when population data is unavailable.

## 3. Deployment and operations

The one-time setup is performed independently. The recurring job has two sequential tasks:

1. `source_landing` runs notebook 02 with the contact_email parameter.
2. `data_pipeline` triggers the existing Spark Declarative Pipeline only after the landing task succeeds.

Databricks manages the pipeline and Auto Loader checkpoints. The full_refresh option is false for routine operation. The job is configured for one concurrent run with queueing enabled. The proposed cadence is once daily at 07:00 America/Chicago, initially paused to permit controlled testing.

The bundle defines the notebooks and workspace resources in databricks.yml and the resources directory. Workspace authentication is managed by the Databricks CLI, and the BLS contact parameter is supplied outside source code. In an existing workspace, binding the resources before deployment avoids creating duplicate jobs or pipelines that write to the same tables. A new workspace does not need binding.

## 4. Validation and evidence

Confirmed during development: the initial setup and landing were run after recreating the schemas; files were successfully downloaded into the BLS and population Volume folders. A subsequent landing run also succeeded. This exercises the initial ingestion and unchanged-source rerun paths.

The following checks should be completed and evidenced with actual workspace results before submission. Do not claim a check passed unless it was observed.

| Check | Evidence / expected result |
|---|---|
| Fresh setup and source landing | Confirmed during development |
| Unchanged-source landing rerun | Confirmed successful; retain output showing files skipped |
| Simulated modified / deleted / failed source | Controlled test demonstrates correct active state, retry behavior and downstream failure handling |
| Bronze vs control-table reconciliation | Every registered active source file matches the captured content hash and size |
| Silver observation uniqueness | No duplicate (series_id, year, period) keys |
| Silver series coverage | All observed series have a descriptive metadata record |
| Silver population | One row per available year; six records in 2013–2018 |
| Q1 output | Reference: mean 322,069,808.00; population standard deviation 3,796,119.94, using the previously observed API data |
| Q2 output | One row per observed series; winning annual value verified for a sample series |
| Q3 output | Gold count equals filtered Silver count; no duplicate years; unmatched population preserved |
| SQL versus PySpark | exceptAll comparison in both directions is empty for each question |
| Job and bundle | Actual successful deployment/run screenshots, with no duplicate active resources |

Update this section with confirmed execution outcomes and screenshot filenames before submitting. The reference Q1 figures were calculated from the retrieved source values, not observed from a live execution of the final notebook.

## 5. Trade-offs and production improvements

| Area | Current choice and trade-off | Next step for production |
|---|---|---|
| Source changes | Compare BLS file size and modification time before downloading; SHA-256 verifies downloaded content. A change that preserves the advertised size/time could go undetected. | Use conditional HTTP requests/ETags where supported, reconcile landed files against the manifest, and introduce periodic checksum validation. |
| Source access | Contact-bearing User-Agent, HTTP status checks and request timeouts. A transient access restriction currently fails the task. | Add bounded retries with backoff, jitter and Retry-After support for transient errors, without attempting to bypass provider access policy. |
| Deletion safety | Reject empty or duplicate source listings before deletion. A partial but valid-looking listing could still cause false removal. | Add anomaly thresholds, deletion approval/tombstone policy, and controlled tests for incomplete listings. |
| Consistency | Temporary file publication and a Delta MERGE reduce partial-file risk, but storage and the control table cannot be updated in one transaction. | Add reconciliation and staging/publish states, immutably version files by checksum, and recover interrupted runs automatically. |
| Data volume | Binary file ingestion and line splitting are simple for the current small files. Large files can be expensive to decode and explode as single records. | Scale with per-format ingestion, partitioned immutable files and targeted incremental transformations. |
| Schema changes | Explicit parsing schemas and expectations stop unexpected data from silently entering Gold. | Add schema-change alerts, quarantined records, provider contract tests and a review process for schema evolution. |
| Reliability | Expectation failures and job task logs are available for diagnosis. | Add operational dashboards, event-log monitoring, failure alerts, and source-to-Gold reconciliation tests. |
| Security | Assignment runs using the workspace user's identity and a parameterized contact email. | Use service principals, least-privilege Volume access, separate analyst grants to Gold, and centrally managed identity/authentication. |
| Deployment | One bundle target reflects the assignment workspace. Catalog/schema names are fixed to rearc_quest in the notebooks. | Parameterize environment configuration consistently; isolate dev/test/prod catalogs and add CI/CD gates. |
| Semantics | Quarterly sums follow the requested definition, even for rates or index-type measures; these sums should not be interpreted as official BLS annual statistics. | Review metric definitions and meaningful aggregations with business stakeholders. |

## 6. AI usage

I used ChatGPT as a development and learning assistant throughout the assignment. It helped me review the requirements, draft and explain Python helper functions, discuss Auto Loader behavior, adapt notebook code to my Unity Catalog layout, and produce Spark SQL and PySpark alternatives. It also assisted with Databricks job and bundle configuration and drafting documentation.

I did not treat generated code as authoritative. I compared the suggested design with the actual assignment, inspected source file headers, reviewed Databricks documentation, and ran the source notebooks in my workspace. Examples of corrections and decisions made during development include:

- Questioning an unnecessarily separate population landing notebook, and combining population JSON retrieval with BLS landing.
- Replacing the earlier suggested legacy population URL with the endpoint supplied in the actual assignment; accounting for the API's numeric year and decimal-form population fields.
- Recognizing that Auto Loader alone does not reconcile source removals or overwritten file versions. Retaining the active content-hash manifest addresses this issue.
- Removing the duplicate DataFrame collection in the BLS download cells, integrating source listing validation and adding deletion processing using the existing helper.
- Removing the deprecated pipeline development property after the Databricks CLI reported a warning during bundle validation.

I am responsible for verifying the code I submit and for being able to explain its behavior in the interview. The documentation and validation checklist do not substitute for executing the final pipeline and comparing both analytical implementations.

## 7. Retrospective

The most technically challenging part of this exercise was the source synchronization design and establishing a reliable definition of the currently active file version. Downloading a file is straightforward; handling repeated runs, modifications, deletions, access restrictions and partial failures without returning stale or duplicate analytical data requires more care.

The second important lesson was understanding the source semantics. The BLS annual average (Q05), overlapping data files and human-readable series metadata materially affect the correctness of the best-year calculation. The population JSON also required an explicit schema that reflects how the API actually represents numbers.

I favored a small number of readable notebooks, explicit data quality checks and a deployment approach that another engineer can reproduce. For a real engagement, I would prioritize controlled change/deletion/failure tests, storage-to-manifest reconciliation, operational monitoring, security and automated deployment across isolated environments before production release.

## References

- BLS source documentation: https://download.bls.gov/pub/time.series/pr/pr.txt
- BLS access policy: https://www.bls.gov/bls/pss.htm
- Data USA API documentation: https://datausa.io/about/api/
- Databricks Auto Loader FAQ: https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq/
- Lakeflow pipeline Python reference: https://docs.databricks.com/aws/en/ldp/developer/python-ref
- Declarative Automation Bundles: https://docs.databricks.com/aws/en/dev-tools/bundles/
