# Step 6: history backfill as a Cloud Run job ("backfill"), same image as the pollers.
# Deploys/updates the job for one kind, then starts one execution (does not wait).
# Re-runnable: the backfill is create-only and resumable, so a second execution only lands
# what is new or missing.
#
#   .\tools\gcp\06_backfill.ps1 -Kind eia
#   .\tools\gcp\06_backfill.ps1 -Kind nyiso -Tasks 8 -Start 2005-01 -End 2026-11
#   .\tools\gcp\06_backfill.ps1 -Kind nyiso -Datasets pal,isolf -Start 2015-07
#   .\tools\gcp\06_backfill.ps1 -Kind weather -Points gs://<bucket>/config/weather_point.csv
#   .\tools\gcp\06_backfill.ps1 -Kind weather -Kinds forecast_d1 -Start 2023-07-01 -Points gs://...
#   .\tools\gcp\06_backfill.ps1 -Kind isd -Tasks 4 -Start 2015 -End 2026
#
# Prereqs: the image contains ingest/backfill.py (pass -Build, or run 03_deploy.ps1 after
# committing). For weather, upload the points file first, e.g.
#   gcloud storage cp models\reference\weather_point.csv gs://<bucket>/config/weather_point.csv
# Weather: keep -Tasks 1. Open-Meteo limits are per IP and the budget is split across tasks.
# ISD (NOAA actual temperatures): -Stations defaults to the copy shipped in the image
# (models/reference/weather_station.csv); a gs://... path works too. NOAA has no quota, but
# stay polite: -Tasks <= 4 (each task fetches sequentially with a pause).
param(
    [Parameter(Mandatory = $true)][ValidateSet("nyiso", "eia", "weather", "isd")][string]$Kind,
    [int]$Tasks = 1,
    [int]$Parallelism = 0,            # 0 = all tasks at once; keep NYISO polite with <= 4
    [string]$Start,                   # nyiso/eia: YYYY-MM; weather: YYYY-MM-DD; isd: YYYY
    [string]$End,
    [string]$Datasets,                # nyiso only, comma-separated
    [string]$Points,                  # weather only: gs://... path of weather_point.csv
    [string]$Kinds,                   # weather only, comma-separated: era5,forecast_d1
    [string]$RefetchPoints,           # weather only: point_ids to fetch again (coordinate fix)
    [string]$Stations = "models/reference/weather_station.csv",  # isd only: local or gs://
    [double]$MaxCalls = 9000,         # weather only: weighted Open-Meteo calls per execution
    [int]$TaskTimeoutSeconds = 0,     # 0 = 3600 (nyiso/eia) or 10800 (weather, hourly cap)
    [string]$Tag,
    [switch]$Build
)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$root = Resolve-Path "$PSScriptRoot\..\.."
if (-not $Tag) { $Tag = (git -C $root rev-parse --short HEAD) }
$ref = "${Image}:$Tag"
if ($Build) {
    Write-Output "Building $ref with Cloud Build"
    Invoke-Gcloud builds submit $root --tag=$ref --region=$Region
}

$BackfillJob = "backfill"
$pollerEmail = "$PollerSA@$Project.iam.gserviceaccount.com"

# Container args. gcloud list flags split on commas; "^;^" switches the delimiter to ";"
# so a comma-separated --datasets/--kinds value survives intact.
$cmdArgs = @("-m", "ingest.backfill", $Kind, "--sink", "gcs:$Bucket")
if ($Start) { $cmdArgs += @("--start", $Start) }
if ($End) { $cmdArgs += @("--end", $End) }
if ($Kind -eq "nyiso" -and $Datasets) { $cmdArgs += @("--datasets", $Datasets) }
if ($Kind -eq "weather") {
    if (-not $Points) { throw "-Points gs://.../weather_point.csv is required for -Kind weather" }
    $cmdArgs += @("--points", $Points, "--max-calls", "$MaxCalls")
    if ($Kinds) { $cmdArgs += @("--kinds", $Kinds) }
    if ($RefetchPoints) { $cmdArgs += @("--refetch-points", $RefetchPoints) }
}
if ($Kind -eq "isd") { $cmdArgs += @("--stations", $Stations) }
$argList = "^;^" + ($cmdArgs -join ";")

if ($TaskTimeoutSeconds -le 0) { $TaskTimeoutSeconds = if ($Kind -eq "weather") { 10800 } else { 3600 } }
if ($Parallelism -le 0) { $Parallelism = $Tasks }

# 2 GiB: a realtime_gen monthly zip is ~85 MB and is held in memory with one member at a time;
# a GHCNh station-year (isd, 2025 on) is ~40 MB of text.
Invoke-Gcloud run jobs deploy $BackfillJob --image=$ref --region=$Region `
    --service-account=$pollerEmail `
    --command=python --args=$argList `
    --tasks=$Tasks --parallelism=$Parallelism --max-retries=1 `
    --task-timeout="${TaskTimeoutSeconds}s" --cpu=1 --memory=2Gi

Write-Output "Starting $BackfillJob ($Kind, $Tasks task(s)); not waiting."
Invoke-Gcloud run jobs execute $BackfillJob --region=$Region --async
Write-Output "Follow: gcloud run jobs executions list --job=$BackfillJob --region=$Region"
Write-Output "Logs:   gcloud logging read 'resource.labels.job_name=$BackfillJob AND jsonPayload.event=backfill_summary' --limit=20"
