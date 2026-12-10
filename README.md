# ChronosLedger

ChronosLedger ingests four Olist CSVs into a shared AWS lakehouse. Batch 1 includes most payments. Batch 2 carries the remaining payments, duplicates, synthetic orphans, and invalid rows. The demo shows late payments updating existing orders and proves that a fresh upload of Batch 2 leaves both gold tables unchanged.

**Flow** S3 bronze → SQS → Lambda validation → manifest and file receipts → Step Functions → Athena → silver and gold Iceberg tables. SQS redrive handles unreadable files and malformed messages. Row-level rejects go to S3 quarantine and are queryable with an error reason in Athena.

## Set up and deploy

Use Python 3.13, AWS CLI v2, and AWS SAM CLI. Each team member uses their own AWS sign-in. The account owner checks the credit balance, expiry, and allowed region before deployment. The examples use a PowerShell profile named `chronos`. Use the sign-in method configured for your account. [AWS CLI sign-in options](https://docs.aws.amazon.com/cli/latest/userguide/cli-chap-authentication.html)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[test]"
.\.venv\Scripts\python.exe -m pytest -q
$Region = 'ap-southeast-2'  # Set this to the region available to your account
$Profile = 'chronos'
$Stack = 'chronosledger-dev'
aws sts get-caller-identity --profile $Profile --region $Region
sam validate --lint --region $Region
sam build
sam deploy --guided --stack-name $Stack --profile $Profile --region $Region --capabilities CAPABILITY_IAM
```

Set the `Environment` parameter to `dev` for development and `demo` for a fresh judging stack. If billing permissions are available, set `BudgetEmail` on the first stack for a **$10 monthly budget** with alerts at $2, $5, and $8. The budget monitors account usage before credits. Confirm the SNS subscription for DLQ email alerts. Athena workgroups enforce a **1 GB per-query scan limit**. Attach the stack's `AnalystPolicyArn` to the team identities that need query-only access to the separate analyst workgroup.

```powershell
$Python = '.\.venv\Scripts\python.exe'
$Cloud = @('--stack', $Stack, '--profile', $Profile, '--region', $Region)
& $Python -m chronosledger @Cloud bootstrap
```

The idempotent bootstrap command creates Athena table definitions and views in the stack's Glue database. Run it before the first upload and after view definition changes.

## Prepare the two batches

Start with the deterministic fixture. It includes delayed payments, a multi-item and multi-payment order, a late parent order, duplicates, and two invalid rows.

```powershell
& $Python -m chronosledger fixture --output data/fixture
```

For the full run, download [Olist's public dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) and extract these files to `data/olist`.

- `olist_orders_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_customers_dataset.csv`

```powershell
& $Python -m chronosledger prepare --input data/olist --output data/olist-batches --seed 42
```

The generator writes shards into `batch1` and `batch2` and saves `audit.json` with row counts, injected rejects, orphan IDs, and the pending cohort. The 5% replay, 1% orphan, and 2% invalid targets use final Batch 2 rows as the denominator. Use a new destination directory each time you prepare data.

## Run and verify

These commands use the fixture. For the full run, point `$Batches` to `data/olist-batches` and use a fresh stack. Upload the same run ID with identical bytes to finish an interrupted upload. For the replay proof, use a **new run ID** and the original Batch 2 folder.

```powershell
$Batches = 'data/fixture'
& $Python -m chronosledger @Cloud probe --run-id dlq-probe-1

& $Python -m chronosledger @Cloud upload --batch-dir "$Batches/batch1" --run-id demo-1
& $Python -m chronosledger @Cloud status --run-id demo-1 --wait
& $Python -m chronosledger @Cloud report --run-id demo-1 --audit "$Batches/audit.json" --phase batch1 --out reports/batch1.json

& $Python -m chronosledger @Cloud upload --batch-dir "$Batches/batch2" --run-id demo-2 --after-run demo-1
& $Python -m chronosledger @Cloud status --run-id demo-2 --wait
& $Python -m chronosledger @Cloud report --run-id demo-2 --audit "$Batches/audit.json" --phase batch2 --out reports/batch2.json

& $Python -m chronosledger @Cloud upload --batch-dir "$Batches/batch2" --run-id demo-2-replay --after-run demo-2
& $Python -m chronosledger @Cloud status --run-id demo-2-replay --wait
& $Python -m chronosledger @Cloud report --run-id demo-2-replay --audit "$Batches/audit.json" --phase batch2 --out reports/replay.json
& $Python -m chronosledger check-replay --before reports/batch2.json --after reports/replay.json
& $Python -m chronosledger @Cloud dlq
```

When given an audit file and phase, the report checks the expected cohort statuses and the injected quarantine records. Reports snapshot the **current** warehouse. Save each report before starting the next upload. The replay check compares global totals, status counts, the complete monthly KPI output, and payment-method results. Open the DLQ in SQS to show the probe message's source key. Its visible-message count can lag redrive.

Run the pruning comparison on the **full Olist dataset**.

```powershell
& $Python -m chronosledger @Cloud pruning --year 2018 --month 1 --out reports/pruning.json
```

The command runs the same aggregation with and without the month predicates, disables result reuse, and saves each query ID and bytes scanned. Its acceptance threshold is a 50% reduction. Athena's 10 MB billing minimum can apply to both queries even when measured scan sizes differ. [Athena pricing](https://aws.amazon.com/athena/pricing/)

### Failure and recovery

- **Invalid rows.** Query `vw_quarantine` by run ID for the error reasons. S3 retains the raw row content.
- **An expected file is damaged or missing.** An unreadable file goes to the DLQ. The missing receipt fails readiness before the run takes the warehouse lock. Upload corrected data under a fresh run ID.
- **A warehouse statement fails or its execution is interrupted.** Check `status` for recorded Athena query IDs. Once the execution and its queries are terminal, call `resume --run-id <id>` with `@Cloud`. The original run retains lock ownership until recovery succeeds. Resume before S3 expires the staging files.
- **A duplicate has conflicting field values.** Silver retains the first accepted payload for the natural key. The duplicate audit records the competing row counts in CloudWatch. The source supplies no trusted row version for ordering conflicting updates.

```powershell
& $Python -m chronosledger @Cloud status --run-id demo-2
& $Python -m chronosledger @Cloud resume --run-id demo-2
& $Python -m chronosledger @Cloud status --run-id demo-2 --wait
```

CloudWatch emits `RowsIngested`, `RowsQuarantined`, `FileDurationMs`, and `BatchDurationMs` in the stack's ChronosLedger namespace. Structured logs include run IDs, source files, reconciliation query IDs, duplicate counts, and failures. The DLQ alarm uses the queue's visible-message count.

## Watch a live run in AWS

Set the console region to the region where you deployed. Open the CloudFormation stack's **Resources** tab to find the workflow, queue, functions, and tables. Keep these tabs open while uploading a batch.

| Console | What to open |
|---|---|
| Step Functions | Select the ChronosLedger state machine, then **Executions** and the run ending in `-a1`. Use **Graph view** or **Table view** to see the state in progress. A resumed run uses `-a2`. |
| Athena | Choose the stack's `-warehouse` workgroup and open **Recent queries**. Open a query for its status or **Query stats**. Use the `-analyst` workgroup for analyst queries. |
| CloudWatch | Open **Log groups** and use `/aws/lambda/chronosledger-demo-ingest` for files and quarantine counts or `/aws/lambda/chronosledger-demo-control` for batch readiness and query IDs. Substitute `dev` when monitoring development. |
| SQS and S3 | Watch the ingestion queue and DLQ in SQS. Browse `bronze/`, `quarantine/`, and `gold/` in the lake bucket. The queue counts are approximate. |
| DynamoDB | Use **Explore table items** on the stack's run table. Look up `pk = run#<run_id>` to see the current phase, status, and Athena query IDs. |

The Step Functions execution is the main live view for a batch. Bronze validation happens before SQL starts. Batch 2 follows Batch 1 so the judge can see the status transition.

### Start a live panel demo

Run this command in the project directory when the panel is ready. It uses the existing Sydney development stack and creates new fixture order IDs for each presentation.

```powershell
.\.venv\Scripts\python.exe -m chronosledger --profile hcl --region ap-southeast-2 live-demo --open
```

The browser board refreshes as the batches step through AWS and displays the actual Athena results as soon as each batch finishes. Use **Open Step Functions execution** on either batch to show the cloud workflow. The terminal prints the board's path if your browser does not open on its own. The first batch shows the two fixture orders as pending. The second shows one match, one amount mismatch, and two quarantined rows. Add `--replay` if the walkthrough has time to verify an additional Batch 2 upload. Each run writes its own board and results under `reports/live-demo/`.

Show the full Olist dashboard separately for production-sized volumes and the partition-pruning result. Start the live command at the beginning of the presentation so the workflow can progress while you explain the architecture.

### Present the full Olist pipeline live

Use the [full-data panel script](scripts/panel-demo.ps1) for Batch 1, Batch 2, and a replay of the exact Batch 2 files. It reads the existing full dataset from `data/olist-batches`. Prepare an empty panel stack before judging, then start the run once the panel is ready.

```powershell
.\scripts\panel-demo.ps1 -Mode Prepare
.\scripts\panel-demo.ps1 -Mode Run
```

The script defaults to the `hcl` profile and Sydney. It prints the Step Functions console link, each batch's results, the quarantine reasons, the exact DLQ probe, and the Athena bytes-scanned comparison. Evidence is saved in `reports/panel/`. For a separate rehearsal or second presentation, use a fresh name such as `-Environment panel2` on both commands. An empty warehouse lets judges see the pending orders before the late payments arrive.

### Use a dedicated analyst role

Deploy [the analyst role template](infra/analyst-access.yaml) with the intended ChronosLedger stack's `AnalystPolicyArn` and the exact ARN of an existing IAM role approved to assume it. This creates a separate role for temporary analyst sessions. The analyst workgroup can query silver and gold, and its only S3 write prefix is `query-results/analyst/`.

## Data definitions and team handoff

Silver uses the brief's four natural keys. Orders supply the purchase period for the four entities. Unresolved records use a null period and acquire the order period when the parent arrives. The fact table independently sums items and payments. A valid payment with no order is an orphan. A known order with no payment is pending. The remaining statuses use a reconciliation tolerance of `0.01`. Delivery SLA uses the actual and estimated timestamps with a signed calendar-day difference.

The KPI table groups actual orders by purchase month and state. Mismatch rate divides by all orders in the group. Late rate divides by orders with a known delivery SLA. Unique buyers use `customer_unique_id`, so two purchases with different `customer_id` values can belong to one buyer. Unknown state is reported as `UNKNOWN`.

| Person | Owns | Demonstrates |
|---|---|---|
| 1 | SAM, IAM, Step Functions, DynamoDB, budget, and monitoring | Deployment, roles, workflow history, and DLQ |
| 2 | Olist preparation, uploader, Lambda validation, and quarantine | Batch upload, injected counts, and reject reasons |
| 3 | Silver, partitions, reconciliation, and delivery SLA | Pending-to-matched and pending-to-mismatch transitions |
| 4 | Monthly KPIs, replay verification, and pruning | Unchanged replay outputs and the Athena scan comparison |

Keep the reports and query IDs for judging. At project close, export the evidence before deleting your stacks. CloudFormation retains the lake bucket for separate retirement.
