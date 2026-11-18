# Shared settings for the GCP scripts. Dot-source: . .\tools\gcp\config.ps1
# Account-specific IDs (project, folder, billing account) live in config.local.ps1, which is
# gitignored. Copy config.local.example.ps1 to config.local.ps1 and fill it in.
$localConfig = Join-Path $PSScriptRoot "config.local.ps1"
if (-not (Test-Path $localConfig)) { throw "Missing $localConfig (copy config.local.example.ps1)" }
. $localConfig   # sets $Project, $ParentFolder, $BillingAcct
$Region        = "us-central1"               # GCS free tier applies in us-central1
$Bucket        = "$Project-landing"
$Topic         = "gridwatch-nyiso"
$Subscription  = "gridwatch-nyiso-audit"     # keeps events readable for evidence (7 days)
$ArRepo        = "gridwatch"
$Image         = "$Region-docker.pkg.dev/$Project/$ArRepo/poller"
$Job           = "nyiso-poller"
$Schedule      = "nyiso-every-5-min"
$PollerSA      = "gridwatch-poller"          # runtime identity of the Cloud Run job
$SchedulerSA   = "gridwatch-scheduler"       # identity Cloud Scheduler uses to start the job

function Invoke-Gcloud {
    # PowerShell 5.1 does not stop on a failing native exe; check the exit code ourselves.
    & gcloud @args
    if ($LASTEXITCODE -ne 0) { throw "gcloud $($args -join ' ') failed with exit code $LASTEXITCODE" }
}

function Test-Gcloud {
    # Run a describe/list command quietly; return $true if it succeeded.
    # Local "Continue": under "Stop", PS 5.1 turns redirected native stderr into an exception.
    $ErrorActionPreference = "Continue"
    $null = & gcloud @args 2>$null
    return ($LASTEXITCODE -eq 0)
}

# EIA-930 stream (second Cloud Run job, same image, hourly)
$EiaTopic        = "gridwatch-eia"
$EiaSubscription = "gridwatch-eia-audit"
$EiaJob          = "eia-poller"
$EiaSchedule     = "eia-hourly"
$EiaSecret       = "eia-api-key"
