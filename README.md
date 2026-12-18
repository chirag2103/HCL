# ChronosLedger

ChronosLedger is an event-driven AWS lakehouse that reconciles Olist orders and payments, tracks delivery SLAs, and publishes a browser dashboard after every successful batch. The pipeline handles delayed payments, duplicate delivery, orphan payments, and invalid records.

![ChronosLedger dashboard showing reconciliation, payments, and monthly results](docs/dashboard.png)

The Sydney Terraform deployment processed **99,441 Olist orders**. Pending orders fell from **9,674 to 4**, 226 invalid rows went to quarantine, and the malformed-file notification reached SQS's dead-letter queue. Replaying Batch 2 preserved Gold totals and row counts. A separate replay recovered on attempt 2 after an intentional interruption and produced the same Gold results. January partition pruning reduced Athena bytes scanned from 901,007 to 64,563 (**92.83%**). [Open the live dashboard](https://gq5hwcqp6iv3qfat3mnrlmvlaq0zbvil.lambda-url.ap-southeast-2.on.aws)

```mermaid
flowchart LR
    A[Olist CSV batches] --> B[S3 Bronze]
    B --> Q[SQS ingestion]
    Q --> L[Lambda validation]
    Q --> D[SQS dead-letter queue]
    L --> R[S3 receipts and staging]
    L --> X[S3 quarantine]
    R --> W[Step Functions]
    W <--> T[DynamoDB run state and lock]
    W --> H[Athena and Glue Catalog]
    H --> S[S3 Silver Iceberg]
    S --> G[S3 Gold Iceberg]
    G --> P[Aggregate publisher]
    P --> F[Private S3 web origin]
    F --> C[Lambda HTTPS dashboard]
    L --> M[CloudWatch]
    W --> M
    H --> M
```

## Deploy with Terraform

Install Python 3.13, Terraform 1.10 or newer, and AWS CLI v2. Use individual team credentials and an AWS profile authorized to provision these services. The script defaults to the existing team setup, profile `hcl` in Sydney. To deploy in Mumbai pass `-Region ap-south-1` to both deploy and demo commands.

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"
.\.venv\Scripts\python.exe -m pytest -q
aws sts get-caller-identity --profile hcl --region ap-southeast-2
.\scripts\deploy-terraform.ps1 -Environment portfolio -Profile hcl -Region ap-southeast-2
```

[State bootstrap](infra/state/main.tf) creates a private, versioned S3 backend. [Application infrastructure](infra/terraform/main.tf) uses S3 backend locking and a separate state key per environment. The deployment script packages Lambda, applies Terraform, exports the resource IDs to `.chronosledger/portfolio.json`, and bootstraps Athena tables and views. Store the bootstrap state from `.build/` in a private backup. Other maintainers can use `-StateBucket` with the existing backend and the same environment parameters. Team members running demos can use the exported configuration with their own authorized profile. The earlier SAM stacks have their own resource names.

Use `-NoDashboard` for isolated rehearsals or fixture testing. Pass `-TrustedAnalystRoleArn` with the exact ARN of your approved IAM role to create a dedicated temporary-session analyst role. [IAM policies](infra/terraform/iam.tf) scope the ingestion, control, workflow, and publisher roles to the resources they use. The analyst workgroup reads Silver and Gold and writes results only to its own results prefix. Pass `-BudgetEmail` to create a $10 account-wide monthly budget before credits and request a subscription for pipeline alarm emails. Both Athena workgroups enforce a 1 GB per-query scan limit.

The default dashboard host is a Lambda Function URL. For an account verified to create CloudFront distributions, select `-DashboardHost cloudfront` to serve the same site through CloudFront with origin access control.

## Run the live full-data demo

Download the four orders, order items, order payments, and customers CSVs from the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into `data/olist`.

```powershell
$Python = '.\.venv\Scripts\python.exe'
& $Python -m chronosledger prepare --input data/olist --output data/olist-batches --seed 42
.\scripts\panel-demo.ps1 -Mode Run -Environment portfolio -Profile hcl -Region ap-southeast-2
```

The generator reserves 10% of the source payment rows for Batch 2. The 5% duplicate, approximately 1% orphan, and approximately 2% invalid targets use final Batch 2 rows as the denominator. The generator records counts and expected outcomes in `audit.json`.

Open the dashboard URL from the Terraform deployment and the Step Functions URL printed by the demo. The warehouse starts empty for Batch 1. Use a fresh environment for another full walkthrough so the previously loaded payments do not mask the transition.

| Panel check | Where to see it |
| --- | --- |
| Terraform and IAM | Open the Terraform and IAM files, then show the scoped execution roles in AWS. |
| Delayed payments | After Batch 1 note the pending count. After Batch 2 watch the dashboard update and use the report's cohort rows to show individual status changes. |
| Idempotency | The script uploads identical Batch 2 files with a fresh run ID. The reports compare totals, status counts, monthly KPI rows, and payment-method totals. |
| Quarantine and DLQ | Check run-scoped reject counts and reasons in Athena. Show the deliberately malformed file in Bronze and its source key in the DLQ message. |
| Partition pruning | Compare the same Gold aggregation with and without month filters. Open the two Athena query IDs in the report to see bytes scanned. |

The demo saves detailed evidence under `reports/panel/<session>/`. The public dashboard visualizes monthly and state KPIs, payment methods, reconciliation status, quarantine reasons, and verified replay and pruning results. It retrieves aggregate JSON over HTTPS and checks for updates every 30 seconds. The dashboard endpoint can read only the website assets and aggregate JSON keys in a dedicated private S3 bucket. Order-level data and raw query results stay in the lake.

## Operate and recover

```powershell
$Python = '.\.venv\Scripts\python.exe'
$Cloud = @('--profile', 'hcl', '--config', '.chronosledger/portfolio.json')
& $Python -m chronosledger @Cloud status --run-id YOUR_RUN_ID --wait --progress
& $Python -m chronosledger @Cloud dlq
& $Python -m chronosledger @Cloud pruning --year 2018 --month 1 --out reports/pruning.json
```

- **Step Functions** shows every Athena step. The DynamoDB run record tracks attempts, query IDs, and lock ownership.
- **CloudWatch** graphs ingestion volume, rejects, queue depth, errors, workflow status, scan volume, and batch duration. Open the operations dashboard named in the exported config.
- **Missing or unreadable source file.** SQS retries unreadable files and moves exhausted messages to its DLQ. If a run cannot pass readiness, submit the corrected batch under a fresh run ID.
- **Failed Athena operation.** Inspect the execution and recorded query IDs. Once those queries are terminal, use `resume --run-id YOUR_RUN_ID` before staging expires. The recovery resumes the original run and retains the warehouse lock until completion.
- **Dashboard publishing failure.** The warehouse can still complete. When the private snapshot exists, retry promotion with `publish-dashboard --run-id YOUR_RUN_ID`. A late retry cannot overwrite a newer dashboard snapshot.
- **Duplicate with conflicting fields.** Silver retains the first accepted payload for the natural key. CloudWatch records competing values as conflict counts.

![CloudWatch graph showing ingested rows and the malformed-file message reaching the DLQ](docs/operations.png)

For fixture testing, deploy a separate environment with `-NoDashboard` and pass its configuration to `live-demo --open --replay`. The fixture exercises pending, matched, amount mismatch, quarantine, and replay without mixing synthetic orders into the portfolio.

## Data model

Four Silver Iceberg tables store orders, items, customers, and payments. They use purchase periods, with unresolved records backfilled when the parent order arrives. The Gold fact independently sums items and payments before joining, so orders with multiple items and multiple payments do not inflate either amount. A known order without payment is pending. A payment without a known order is an orphan. Reconciliation compares amounts with a R$0.01 tolerance.

Monthly Gold KPIs group actual orders by purchase month and state. Mismatch rate divides by all orders in the group. Late delivery rate divides by orders with a known SLA outcome. Unique buyers use `customer_unique_id`.

## Portfolio and team ownership

| Person | Owns |
| --- | --- |
| 1 | Terraform, IAM, Step Functions, DynamoDB, and CloudWatch |
| 2 | Olist batch preparation, SQS/Lambda ingestion, quarantine, and DLQ |
| 3 | Silver Iceberg, Gold reconciliation, delivery SLA, and partition pruning |
| 4 | Dashboard, aggregate publication, verification, and CI |

**Résumé bullet** — Built a Terraform-managed AWS lakehouse with S3, SQS, Lambda, Step Functions, Athena, and Iceberg to reconcile 99,441 Olist orders. Verified idempotent batch replay, reduced Athena scan volume by 92.83% for a monthly query, and published an interactive KPI dashboard.

[CI](.github/workflows/ci.yml) runs local tests, checks dashboard JavaScript, and validates both Terraform configurations without AWS credentials.
