[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet('Prepare', 'Run')]
    [string]$Mode,
    [ValidatePattern('^[a-z][a-z0-9]{0,10}$')]
    [string]$Environment = 'panel',
    [string]$Profile = 'hcl',
    [string]$Region = 'ap-southeast-2'
)

$ErrorActionPreference = 'Stop'
$Repo = Split-Path -Parent $PSScriptRoot
$Config = Join-Path $Repo ".chronosledger/$Environment.json"
$Cloud = @('--config', $Config, '--profile', $Profile, '--region', $Region)
$AwsOptions = @('--profile', $Profile, '--region', $Region, '--no-cli-pager')
$Python = Join-Path $Repo '.venv/Scripts/python.exe'
$Batches = Join-Path $Repo 'data/olist-batches'
$Audit = Join-Path $Batches 'audit.json'

function Invoke-Chronos {
    & $Python -u -m chronosledger @Cloud @args
    if ($LASTEXITCODE) { throw "ChronosLedger failed: $($args -join ' ')" }
}

function Invoke-PanelAws {
    & aws @args @AwsOptions
    if ($LASTEXITCODE) { throw "AWS CLI failed: $($args[0]) $($args[1])" }
}

Push-Location -LiteralPath $Repo
try {
    if (-not (Test-Path -LiteralPath $Python -PathType Leaf)) {
        throw 'Set up the project Python environment in .venv first.'
    }
    foreach ($name in @('audit.json', 'batch1/batch.json', 'batch2/batch.json')) {
        if (-not (Test-Path -LiteralPath (Join-Path $Batches $name) -PathType Leaf)) {
            throw "Prepare the full Olist batches in data/olist-batches first. Missing: $name"
        }
    }
    $dataset = Get-Content -Raw -LiteralPath $Audit | ConvertFrom-Json
    if (-not $dataset.source_rows.orders -or -not $dataset.held_back_payments) {
        throw 'The audit file must come from the full Olist prepare command.'
    }

    if ($Mode -eq 'Prepare') {
        & (Join-Path $PSScriptRoot 'deploy-terraform.ps1') -Environment $Environment -Profile $Profile -Region $Region -NoDashboard:($Environment -ne 'portfolio')
        return
    }

    if (-not (Test-Path -LiteralPath $Config)) { throw "Prepare the Terraform environment $Environment first." }
    $outputs = Get-Content -Raw -LiteralPath $Config | ConvertFrom-Json
    $workflow = $outputs.WorkflowArn
    if (-not $workflow -or -not $outputs.DeadLetterQueueUrl) {
        throw "Run Prepare for $Environment before the demo."
    }
    $earlier = Invoke-PanelAws stepfunctions list-executions --state-machine-arn $workflow --max-items 1 --query 'executions[].name' --output json | ConvertFrom-Json
    if ($earlier) {
        throw "$Environment has already started a batch. Prepare a new environment to show the original pending state."
    }

    $sessionId = 'panel-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
    $reportDir = Join-Path $Repo "reports/panel/$sessionId"
    New-Item -ItemType Directory -Path $reportDir | Out-Null
    Write-Host "Watch live: https://$Region.console.aws.amazon.com/states/home?region=$Region#/statemachines/view/$workflow"
    Write-Host "Athena workgroup: $($outputs.AthenaWorkGroup)"
    if ($outputs.DashboardUrl) { Write-Host "Open analytics at $($outputs.DashboardUrl)" }
    Write-Host "Open $($outputs.OperationsDashboard) in CloudWatch"

    $probeId = "$sessionId-poison"
    $probeKey = "bronze/$probeId/payments/part-9999.csv"
    Invoke-Chronos probe --run-id $probeId

    $previous = $null
    foreach ($stage in @('batch1', 'batch2', 'replay')) {
        $runId = "$sessionId-$stage"
        $batch = if ($stage -eq 'batch1') { 'batch1' } else { 'batch2' }
        $path = Join-Path $reportDir "$stage.json"
        $upload = @('upload', '--batch-dir', (Join-Path $Batches $batch), '--run-id', $runId)
        if ($previous) { $upload += @('--after-run', $previous) }

        Write-Host "Running $stage ($runId)"
        Invoke-Chronos @upload --progress | Out-Null
        Invoke-Chronos status --run-id $runId --wait --progress | Out-Null
        Invoke-Chronos report --run-id $runId --audit $Audit --phase $batch --out $path | Out-Null
        $report = Get-Content -Raw -LiteralPath $path | ConvertFrom-Json
        $previous = $runId
        $report.queries.statuses.rows | Format-Table reconciliation_status, orders -AutoSize
        $report.queries.cohort.rows | Format-Table order_id, reconciliation_status, expected_total, paid_total -AutoSize
        $report.queries.totals.rows | Format-Table fact_rows, orders, gmv, paid_total -AutoSize
        if ($stage -eq 'batch2') {
            $quarantine = $report.queries.quarantine.rows
            $rate = 100 * $quarantine.Count / $report.run.counts.rows
            Write-Host ('Batch 2 quarantine: {0} / {1} rows ({2:F2}%)' -f $quarantine.Count, $report.run.counts.rows, $rate)
            $quarantine | Group-Object error_reason | Format-Table Name, Count -AutoSize
        }
    }

    & $Python -m chronosledger check-replay --before (Join-Path $reportDir 'batch2.json') --after (Join-Path $reportDir 'replay.json')
    if ($LASTEXITCODE) { throw 'Replay comparison failed.' }

    $messageFound = $false
    for ($poll = 0; $poll -lt 5 -and -not $messageFound; $poll++) {
        $receive = @('sqs', 'receive-message', '--queue-url', $outputs.DeadLetterQueueUrl,
            '--max-number-of-messages', '10', '--visibility-timeout', '0', '--wait-time-seconds', '3')
        $response = Invoke-PanelAws @receive --query 'Messages[].Body' --output json | ConvertFrom-Json
        foreach ($body in $response) {
            foreach ($record in ($body | ConvertFrom-Json).Records) {
                if ([System.Net.WebUtility]::UrlDecode($record.s3.object.key) -eq $probeKey) {
                    $messageFound = $true
                }
            }
        }
    }
    $dlqEvidence = @{ source_key = $probeKey; found = $messageFound; queue_url = $outputs.DeadLetterQueueUrl }
    $dlqEvidence | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $reportDir 'dlq.json') -Encoding UTF8
    if ($messageFound) { Write-Host "DLQ confirmed: $probeKey" }
    Invoke-Chronos pruning --year 2018 --month 1 --out (Join-Path $reportDir 'pruning.json')
    if ($outputs.DashboardBucket) {
        $pruning = Get-Content -Raw -LiteralPath (Join-Path $reportDir 'pruning.json') | ConvertFrom-Json
        $verification = @{
            run_id = "$sessionId-replay"
            replay_verified = $true
            dlq_verified = $messageFound
            reduction_pct = $pruning.reduction_pct
            period = $pruning.period
            all_months_bytes = $pruning.all_months.bytes_scanned
            single_month_bytes = $pruning.single_month.bytes_scanned
        }
        $verificationPath = Join-Path $reportDir 'verification.json'
        [IO.File]::WriteAllText($verificationPath, ($verification | ConvertTo-Json), [Text.UTF8Encoding]::new($false))
        Invoke-PanelAws s3api put-object --bucket $outputs.DashboardBucket --key verification.json --body $verificationPath --content-type application/json --cache-control 'public, max-age=30' | Out-Null
    }
    Write-Host "Reports: $reportDir"
    if (-not $messageFound) { throw "The exact probe message was not observed in the DLQ: $probeKey" }
} finally {
    Pop-Location
}
