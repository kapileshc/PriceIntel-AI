# PriceIntel AI

An industrial parts pricing portfolio project with an offline dashboard, an AWS batch pipeline, a demand forecast and an evidence-backed pricing analyst. The dataset covers January 2023 through December 2025. Every transaction, product, customer and supplier is synthetic. All amounts use USD.

**Start here.** Open [the pricing review](sample/report.html) in a browser. No server, network access, AWS credentials or Python installation is needed to explore the packaged results.

## A two-minute demo

1. Look at the 1,243 below-cost transactions out of 1,000,000. Their gross loss is $88,819.58. Undercarriage contributes $26,826.37, the largest share at 30.2%.
2. Choose **2025**, **India**, and **Hydraulics**. The report shows 6,887 orders, 22,604 units, $31.52 million in sales, a 27.1% gross margin and ten sales below cost.
3. Run query 3 in [the SQL examples](sql/review.sql) against the included SQLite database to verify that slice independently. Query 2 ranks the category and region combinations worth investigating.

These results describe a simulated portfolio. They provide no evidence of real company performance, savings, or the effect of a price change.

## Run locally

Extract the ZIP contents into a fresh project folder. Commands below assume PowerShell, the Windows Python launcher and Python 3.12 with SQLite 3.31 or newer. Phase 1 uses only the Python standard library. On macOS or Linux replace `py -3.12` with `python3`.

```powershell
Set-Location 'D:\project\PriceIntel-AI\PriceIntel-AI-Phase-1'
Start-Process .\sample\report.html
py -3.12 -m priceintel verify
py -3.12 -m unittest discover -s tests -v
```

To generate a new dataset and export compressed CSV files, run the following commands. Choose unused destination folders for each run. The bundled sample stays intact.

```powershell
py -3.12 -m priceintel build --rows 1000000 --seed 42 --out build
py -3.12 -m priceintel verify --source build
py -3.12 -m priceintel export --source build --out new-exports
```

For a quick smoke test, use 10,000 rows and a different output directory. The product catalog and calendar remain fixed, so many months will have zero sales in a small run. Reproducible comparisons should use the same Python version, seed, row count and generator code.

## Phase 2 batch pipeline

The pipeline stages nine gzip source tables under `raw/v1/<batch-id>/`. The batch ID is derived from the SHA-256 digests of the compressed files and the SQLite expectations. The manifest records the file names, byte lengths, checksums, expected row counts, baseline totals and the SQLite dashboard slice. `exports/monthly_pricing.csv.gz` serves as the local comparison reference.

The Glue 5.0 job parses explicit CSV column types, validates source counts and keys, and writes Snappy Parquet into `curated/v1/<batch-id>/<attempt-id>/`. The `sales` fact includes effective list prices, costs, segment and category. Its directory partitions use `sale_year=YYYY/sale_month=M`. The monthly table starts with the pricing calendar, joins one aggregated competitor midpoint per SKU, region and month, and retains zero-sales months with null realized prices. Financial totals use 64-bit integer cents. [Glue 5.0 runtime](https://docs.aws.amazon.com/glue/latest/dg/migrating-version-50.html)

The runner registers attempt-specific external tables in Athena and checks their Parquet data against the manifest. That includes primary and foreign keys, quote coverage, month-level and global reconciliation, inventory continuity and stock balances, and the dashboard slice. Athena projects the sales partitions from the directory names. [Athena partition projection](https://docs.aws.amazon.com/athena/latest/ug/partition-projection.html)

### Local validation

```powershell
python -m pip install duckdb
python -m phase2 local
python -m unittest phase2.test_pipeline -v
```

The local command uses the same transformation and reconciliation SQL, writes scratch Parquet, then reads it back and compares all fields of all 21,600 monthly rows with the SQLite export. To exercise the Glue transform under local Spark, install `pyspark==3.5.4` and use a Spark-compatible Java runtime such as Java 17, then run `python -m phase2 local --engine spark`. On Windows, a local Spark environment may require Hadoop's Windows utilities. For a regenerated dataset, add `--baseline build --exports new-exports`.

| Measure | Full seed-42 batch | India / Hydraulics / 2025 |
| --- | ---: | ---: |
| Transactions | 1,000,000 | 6,887 |
| Units | 3,233,793 | 22,604 |
| Revenue cents | 130,910,472,388 | 3,151,507,976 ($31,515,079.76) |
| Gross profit cents | 44,236,286,262 | 852,986,733 |
| Discount cents | 9,291,847,336 | 226,400,601 |
| Monthly SKU-region rows | 21,600 | |
| Below-cost transactions | | 10 |

Phase 1 passed all 23 quality checks and 11 tests. The full-batch local Parquet run matched the totals above and all monthly rows. All five review queries ran locally, and query 3 matched SQLite. A seeded 100-transaction run retained all 21,600 calendar rows, including zero-sales months. In that batch, introducing a duplicate transaction ID caused validation to fail. Six Phase 2 regression tests covered validation failure, retries, concurrent publication, immutable uploads, and partition projection.

Local Spark 3.5.4 also matched the full-batch totals in memory. The Spark Parquet write could not run on this Windows host because Hadoop's Windows utilities were missing. DuckDB completed the Parquet read and write checks.

### AWS configuration and run

Confirm the target AWS account ID and region before running the following commands. Use an existing S3 bucket in that account and region, an enabled Athena engine 3 workgroup that allows the client to specify an S3 results location, and an existing IAM execution role trusted by Glue. The CLI verifies the caller's account, bucket owner and bucket region before writing. The job uses two G.1X workers with a 30-minute timeout.

- The caller needs STS identity access, S3 bucket location and listing, and reads and writes under the pipeline prefixes. Deployment also requires Glue job creation and `iam:PassRole` on the execution role. Running the batch requires Glue job read/start/status, Glue database and table creation and metadata access, and Athena workgroup read, query execution, status and result access.
- The Glue role needs S3 reads for `artifacts/` and `raw/`, listing and writes for its `curated/` output, and CloudWatch Logs permissions. If the bucket uses SSE-KMS, grant the relevant principals KMS access for the prefixes they read or write.

```powershell
python -m pip install boto3
$awsTarget = @('--profile', '<profile>', '--account', '<12-digit-id>', '--region', '<region>', '--bucket', '<bucket>')
python -m phase2 deploy-job @awsTarget --role '<glue-execution-role-arn>'
python -m phase2 stage @awsTarget
python -m phase2 run @awsTarget --workgroup '<athena-workgroup>'
```

`stage` is optional because `run` stages the source files as needed. Omit `--profile` to use the default credential chain. Glue writes to a fresh attempt path on every unpublished run, so partial output cannot be appended to on retry. After Athena passes, the runner conditionally creates `published/v1/<batch-id>.json`, which records the database, S3 locations, Glue run ID and observed checks. A repeat run returns that record, and only one concurrent attempt can win publication. Treat this record as the publication authority when choosing the database. Failed and losing attempts can leave Parquet, query results and candidate catalog tables for inspection. [S3 conditional writes](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html)

In the Athena query editor, select the database recorded in the publication and run [the Athena review queries](sql/athena/review.sql). Query 3 reproduces the dashboard slice. S3 staging, Glue execution, Athena registration and validation, and cloud publication still need a live run. This environment has no configured AWS credentials and the target account and region have yet to be confirmed.

## Demand forecast and pricing analyst

The offline workflow uses the verified SQLite snapshot. Open the dashboard to explore the historical figures, then run the forecast and ask the analyst to reproduce a dashboard slice.

```powershell
python -m pip install numpy
python -m priceintel_product forecast --out build/my-forecast
python -m priceintel_product ask 'Show the India Hydraulics dashboard for 2025, including below-cost sales.'
python -m priceintel_product ask 'Which categories had the largest below-cost losses in 2025?'
python -m unittest priceintel_product.test_product -v
```

The forecast covers one month ahead at SKU × region grain. The seasonal-naive baseline uses units from the same month a year earlier. The ridge model uses lagged units, trailing demand averages, calendar seasonality, region and category. It scales each series using its preceding 12 months. January–December 2023 supplies lag history. The model fits 2024 targets, selects its regularization and the preferred model on January–June 2025, and evaluates a fixed refit on July–December 2025. Each test prediction uses only the actuals already observable at that monthly forecast origin. After evaluation, the selected model is refit with all available history for the sample forecast.

| Synthetic evaluation | Ridge | Seasonal naive |
| --- | ---: | ---: |
| Validation MAE, units per SKU-region-month | 22.83 | 30.18 |
| Validation WAPE | 14.24% | 18.83% |
| Held-out MAE, units per SKU-region-month | 22.27 | 30.18 |
| Held-out WAPE | 14.60% | 19.79% |

Each evaluation covers 3,600 SKU-region-months. WAPE is total absolute error divided by total actual units. The local run selected ridge and wrote 600 January 2026 forecasts as of December 31, 2025. This retrospective forecast demonstrates the model on synthetic demand. The output directory contains `metrics.json`, `model.json`, `predictions.csv` and `source.json`.

The analyst supports sales, margin, discounts, below-cost rankings, competitor price comparisons and monthly trends. It applies optional year, market and category filters to a fixed read-only report query. The dashboard answer reports 6,887 transactions, 22,604 units, $31,515,079.76 in revenue, a 27.1% gross margin and 10 below-cost sales. The response includes the exact SQL, result rows and source identifier.

### SageMaker and Bedrock run

Run these commands after the Phase 2 publication passes. Use the same confirmed account and region. Set the batch ID from the Phase 2 output and use the workgroup from that run.

```powershell
$publishedBatch = @('--batch', '<published-batch-id>', '--workgroup', '<athena-workgroup>')
python -m priceintel_product forecast-aws @awsTarget @publishedBatch --role '<sagemaker-role-arn>' --image '<regional-sklearn-training-image-uri>' --out build/sagemaker-forecast
python -m priceintel_product ask-aws @awsTarget @publishedBatch --model '<bedrock-model-id-or-inference-profile>' 'Show the India Hydraulics dashboard for 2025.'
```

- The SageMaker command reads the validated monthly panel from Athena and submits the same training script used locally. It runs a single CPU training instance, downloads its model archive and records the query and job IDs. Use a regional SageMaker scikit-learn CPU training image, and an execution role trusted by SageMaker with S3 read access to `artifacts/forecast/` and the batch input, write access to its forecast output prefix, and logging permissions. The caller needs Athena results access, SageMaker create/describe training job permissions and `iam:PassRole` on that role. [SageMaker scikit-learn images](https://docs.aws.amazon.com/sagemaker/latest/dg/pre-built-docker-containers-scikit-learn-spark.html) · [Training storage paths](https://docs.aws.amazon.com/sagemaker/latest/dg/model-train-storage-env-var-summary.html)
- The Bedrock command uses Converse to classify the question and select supporting rows from the resulting Athena evidence. Application code validates the request and evidence indices and calculates all displayed figures from the returned rows. The response includes the batch ID, Athena query ID, results and highlighted row IDs. Use an enabled Converse model or inference profile and grant the caller `bedrock:InvokeModel` and the Athena and S3 permissions for the published batch. [Bedrock Converse](https://docs.aws.amazon.com/bedrock/latest/userguide/conversation-inference.html)

The local forecast and analyst ran successfully. Live SageMaker training and Bedrock inference remain unverified pending the AWS target and credentials.

## Project map

| Path | Contents |
| --- | --- |
| [Business requirements](docs/requirements.md) | Decisions, acceptance criteria, limitations and handoff |
| [Data model](docs/model.md) | Keys, units, simulation assumptions and KPI definitions |
| [SQLite schema](priceintel/schema.sql) | Nine tables, two analytical views and constraints |
| [Generator](priceintel/generate.py) | Seeded data, batch inserts and indexes |
| [Validation](priceintel/quality.py) | Relational integrity, stock continuity, financial reconciliation |
| [Run evidence](sample/quality.json) | Seed, record counts, 23 checks and exact cent totals |
| [Monthly extract](sample/monthly_summary.csv) | 1,080 region, category and month combinations |
| `sample/pricing.sqlite` | Queryable full dataset |
| `exports/` | Gzip CSV files for all tables and the monthly pricing view |
| [Phase 2 CLI](phase2/__main__.py) | Local check, staging, Glue deployment and verified publication |
| [Athena review](sql/athena/review.sql) | Reconciliation, margin, discount, below-cost and market comparisons |
| [Forecast training](priceintel_product/forecast.py) | Chronological backtest, seasonal baseline and SageMaker entry point |
| [Pricing analyst](priceintel_product/analyst.py) | Validated question filters, pricing reports and evidence rendering |
| `tests/` and `.github/workflows/` | Local tests and a proposed Windows/Linux CI workflow |

The database and bulk CSV exports are ignored by Git to keep the source repository small. After cloning just the source, run the build command before using `verify --source build`. The included HTML and CSV summary are snapshots. A new build writes its own copies.

## Scope

The product demonstrates the pricing workflow from data validation through forecasting and historical analysis. The metrics and forecasts describe the synthetic portfolio.
