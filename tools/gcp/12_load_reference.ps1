# Step 12: seed Cloud SQL from models/reference (SCD2 upserts) and export the tables to the
# landing bucket (reference/{table}/{YYYYMMDD}_{sha16}.csv), from where volume-sync copies them
# into the Databricks Volume and Snowflake's REFERENCE stage reads them.
#   powershell -ExecutionPolicy Bypass -File tools\gcp\12_load_reference.ps1 [-SkipDdl] [-PriceNodes <csv>]
# Connects through the Cloud SQL Python Connector with your gcloud ADC; the password is read
# from Secret Manager into this process only.
param([switch]$SkipDdl, [string]$PriceNodes)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
$root = Resolve-Path "$PSScriptRoot\..\.."
$py = Join-Path $root ".venv\Scripts\python.exe"
$conn = & gcloud sql instances describe gridwatch-ref --project=$Project --format="value(connectionName)"
if ($LASTEXITCODE -ne 0 -or -not $conn) { throw "Cloud SQL instance gridwatch-ref not found (run 05_cloudsql.ps1)" }
$env:GRIDWATCH_PG_INSTANCE = $conn
$env:GRIDWATCH_PG_DB = "gridwatch"
$env:GRIDWATCH_PG_USER = "gridwatch"
$env:GRIDWATCH_PG_PASSWORD = (& gcloud secrets versions access latest --secret=cloudsql-gridwatch-password --project=$Project) -join ""
try {
    Push-Location $root
    $loadArgs = @("-m", "models.cloudsql.load_reference")
    if (-not $SkipDdl) { $loadArgs += "--apply-ddl" }
    if ($PriceNodes) { $loadArgs += @("--price-nodes", $PriceNodes) }
    & $py @loadArgs
    if ($LASTEXITCODE -ne 0) { throw "load_reference failed" }
    & $py -m models.cloudsql.export_reference --sink "gcs:$Bucket"
    if ($LASTEXITCODE -ne 0) { throw "export_reference failed" }
} finally {
    Pop-Location
    Remove-Item Env:GRIDWATCH_PG_PASSWORD -ErrorAction SilentlyContinue
}
Write-Output "Step 12 done. Stop the instance when idle: gcloud sql instances patch gridwatch-ref --activation-policy=NEVER"
