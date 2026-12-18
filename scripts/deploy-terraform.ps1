[CmdletBinding()]
param(
    [ValidatePattern('^[a-z][a-z0-9]{0,10}$')]
    [string]$Environment = 'portfolio',
    [string]$Profile = 'hcl',
    [string]$Region = 'ap-southeast-2',
    [string]$StateBucket,
    [string]$TrustedAnalystRoleArn,
    [string]$BudgetEmail = '',
    [ValidateSet('lambda', 'cloudfront')]
    [string]$DashboardHost = 'lambda',
    [switch]$NoDashboard
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
$build = Join-Path $repo '.build'
$app = Join-Path $repo 'infra/terraform'
$state = Join-Path $repo 'infra/state'
$python = Join-Path $repo '.venv/Scripts/python.exe'
$config = Join-Path $repo ".chronosledger/$Environment.json"
$originalTerraformData = $env:TF_DATA_DIR
$originalAwsProfile = $env:AWS_PROFILE

function Invoke-Terraform {
    & terraform @args
    if ($LASTEXITCODE) { throw "Terraform failed with exit code $LASTEXITCODE" }
}

Push-Location -LiteralPath $repo
try {
    if (-not (Test-Path -LiteralPath $python)) {
        throw 'Create .venv and install the project as described in README.md.'
    }
    New-Item -ItemType Directory -Force -Path $build, (Split-Path $config -Parent) | Out-Null
    $package = Join-Path $build 'lambda'
    if (Test-Path -LiteralPath $package) {
        $expected = [IO.Path]::GetFullPath((Join-Path $repo '.build/lambda'))
        if ((Resolve-Path -LiteralPath $package).Path -ne $expected) { throw 'Unexpected Lambda build directory' }
        if ((Get-Item -LiteralPath $package).Attributes -band [IO.FileAttributes]::ReparsePoint) { throw 'Unexpected Lambda build link' }
        Remove-Item -LiteralPath $package -Recurse -Force
    }
    New-Item -ItemType Directory -Path $package | Out-Null
    if (Get-Command uv -ErrorAction SilentlyContinue) {
        & uv pip install --link-mode copy --python $python --target $package -r src/requirements.txt
    } else {
        & $python -m pip install --disable-pip-version-check --no-compile --target $package -r src/requirements.txt
    }
    if ($LASTEXITCODE) { throw 'Lambda dependency packaging failed.' }
    $code = Join-Path $package 'chronosledger'
    New-Item -ItemType Directory -Path $code | Out-Null
    Get-ChildItem -LiteralPath (Join-Path $repo 'src/chronosledger') -File -Filter '*.py' |
        Copy-Item -Destination $code

    $env:AWS_PROFILE = $Profile
    $account = & aws sts get-caller-identity --region $Region --profile $Profile --query Account --output text --no-cli-pager
    if ($LASTEXITCODE -or $account -notmatch '^[0-9]{12}$') { throw 'AWS account lookup failed.' }

    $stateOptions = @("-var=region=$Region", "-var=aws_profile=$Profile")
    if (-not $StateBucket) {
        $env:TF_DATA_DIR = Join-Path $build 'terraform-state'
        $bootstrapState = Join-Path $build "bootstrap-$account-$Region.tfstate"
        Invoke-Terraform "-chdir=$state" init -input=false -reconfigure "-backend-config=path=$bootstrapState"
        Invoke-Terraform "-chdir=$state" apply -input=false -auto-approve @stateOptions
        $StateBucket = Invoke-Terraform "-chdir=$state" output -raw bucket
    }

    $env:TF_DATA_DIR = Join-Path $build "terraform-$account-$Region-$Environment"
    $backend = @("-backend-config=bucket=$StateBucket", "-backend-config=region=$Region",
        "-backend-config=key=chronosledger/$Environment.tfstate", "-backend-config=profile=$Profile",
        '-backend-config=encrypt=true', '-backend-config=use_lockfile=true')
    Invoke-Terraform "-chdir=$app" init -input=false -reconfigure @backend
    $applyOptions = $stateOptions + @("-var=environment=$Environment", "-var=budget_email=$BudgetEmail", "-var=dashboard_host=$DashboardHost")
    if ($TrustedAnalystRoleArn) { $applyOptions += "-var=trusted_analyst_role_arn=$TrustedAnalystRoleArn" }
    if ($NoDashboard) { $applyOptions += '-var=dashboard_enabled=false' }
    Invoke-Terraform "-chdir=$app" apply -input=false -auto-approve @applyOptions
    $outputs = Invoke-Terraform "-chdir=$app" output -json project
    [IO.File]::WriteAllText($config, ($outputs -join [Environment]::NewLine), [Text.UTF8Encoding]::new($false))
    & $python -m chronosledger --profile $Profile --config $config bootstrap | Out-Null
    if ($LASTEXITCODE) { throw 'Athena bootstrap failed.' }
    Write-Host "Terraform configuration saved to $config"
    $dashboard = (Get-Content -Raw -LiteralPath $config | ConvertFrom-Json).DashboardUrl
    if ($dashboard) { Write-Host "Open the dashboard at $dashboard" }
} finally {
    $env:TF_DATA_DIR = $originalTerraformData
    $env:AWS_PROFILE = $originalAwsProfile
    Pop-Location
}

