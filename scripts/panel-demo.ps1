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
$Stack = "chronosledger-$Environment"
$Cloud = @('--stack', $Stack, '--profile', $Profile, '--region', $Region)
$AwsOptions = @('--profile', $Profile, '--region', $Region, '--no-cli-pager')
$Python = Join-Path $Repo '.venv/Scripts/python.exe'
$Sam = Join-Path $Repo '.venv/Scripts/sam.exe'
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
        if (-not (Test-Path -LiteralPath $Sam -PathType Leaf)) {
            $Sam = (Get-Command sam -ErrorAction Stop).Source
        }
        & $Sam build --profile $Profile --region $Region
        if ($LASTEXITCODE) { throw 'SAM build failed.' }
        $deploy = @('--stack-name', $Stack, '--resolve-s3', '--profile', $Profile, '--region', $Region,
            '--capabilities', 'CAPABILITY_IAM', '--parameter-overrides', "Environment=$Environment",
            '--no-confirm-changeset', '--no-fail-on-empty-changeset')
        & $Sam deploy @deploy
        if ($LASTEXITCODE) { throw "SAM deployment failed for $Stack." }
        Invoke-Chronos bootstrap | Out-Null
        Write-Host "$Stack is deployed and the Athena tables are ready."
        return
    }

    $stackOutputs = Invoke-PanelAws cloudformation describe-stacks --stack-name $Stack --query 'Stacks[0].Outputs' --output json | ConvertFrom-Json
    $outputs = @{}
    foreach ($entry in $stackOutputs) { $outputs[$entry.OutputKey] = $entry.OutputValue }
    $workflow = $outputs.WorkflowArn
    if (-not $workflow -or -not $outputs.DeadLetterQueueUrl) {
        throw "Run Prepare for $Stack before the demo."
    }
    $earlier = Invoke-PanelAws stepfunctions list-executions --state-machine-arn $workflow --max-items 1 --query 'executions[].name' --output json | ConvertFrom-Json
    if ($earlier) {
        throw "$Stack has already started a batch. Prepare a new environment to show the original pending state."
    }

    $sessionId = 'panel-' + [guid]::NewGuid().ToString('N').Substring(0, 8)
    $reportDir = Join-Path $Repo "reports/panel/$sessionId"
    New-Item -ItemType Directory -Path $reportDir | Out-Null
    Write-Host "Watch live: https://$Region.console.aws.amazon.com/states/home?region=$Region#/statemachines/view/$workflow"
    Write-Host "Athena workgroup: $($outputs.AthenaWorkGroup)"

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
        Invoke-Chronos @upload | Out-Null
        Invoke-Chronos status --run-id $runId --wait | Out-Null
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
    Write-Host "Reports: $reportDir"
    if (-not $messageFound) { throw "The exact probe message was not observed in the DLQ: $probeKey" }
} finally {
    Pop-Location
}
