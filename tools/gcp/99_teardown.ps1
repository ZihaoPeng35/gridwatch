# Teardown. Default: PAUSE only (stops all compute, keeps data and config).
#   powershell -File tools\gcp\99_teardown.ps1            # pause schedulers, stop Cloud SQL,
#                                                         # pause the Databricks stream schedule
#   powershell -File tools\gcp\99_teardown.ps1 -Delete    # delete every GCP resource we created
# -DryRun reports what would be paused. Deleting asks for confirmation; export docs/evidence
# first (tools\gcp\export_evidence.ps1). Snowflake: run models/snowflake/99_teardown.sql.
param([switch]$Delete, [switch]$DryRun)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$root = Resolve-Path "$PSScriptRoot\..\.."
$schedules = @($Schedule, $EiaSchedule, "volume-sync-every-5-min")
$jobs = @($Job, $EiaJob, "volume-sync", "backfill")
$subs = @($Subscription, $EiaSubscription, "$Topic-volume-sync", "$EiaTopic-volume-sync")
$secrets = @($EiaSecret, "databricks-token", "cloudsql-gridwatch-password")
$sqlInstance = "gridwatch-ref"

function Step([string]$what, [scriptblock]$do) {
    if ($DryRun) { Write-Output "DRY RUN: would $what" } else { & $do; Write-Output "Done: $what" }
}

# --- Pause: no more scheduled compute anywhere
foreach ($s in $schedules) {
    if (Test-Gcloud scheduler jobs describe $s --location=$Region) {
        $state = & gcloud scheduler jobs describe $s --location=$Region --format="value(state)"
        if ($state -eq "ENABLED") {
            Step "pause scheduler $s" { Invoke-Gcloud scheduler jobs pause $s --location=$Region }
        } else { Write-Output "Scheduler $s already $state" }
    }
}
if (Test-Gcloud sql instances describe $sqlInstance) {
    $policy = & gcloud sql instances describe $sqlInstance --format="value(settings.activationPolicy)"
    if ($policy -ne "NEVER") {
        Step "stop Cloud SQL $sqlInstance" {
            Invoke-Gcloud sql instances patch $sqlInstance --activation-policy=NEVER --quiet
        }
    } else { Write-Output "Cloud SQL $sqlInstance already stopped" }
}
if (Get-Command databricks -ErrorAction SilentlyContinue) {
    Step "pause the Databricks gridwatch-stream schedule" {
        Push-Location $root
        try { & databricks bundle deploy -p $DatabricksProfile --var stream_pause=PAUSED }
        finally { Pop-Location }
    }
}
if ($DryRun -or -not $Delete) { Write-Output "Paused only. Re-run with -Delete to remove resources."; exit 0 }

# --- Delete (asks first)
$answer = Read-Host ("Type DELETE to remove schedulers, Cloud Run jobs, Pub/Sub, secrets, Cloud SQL " +
    "$sqlInstance, the Artifact Registry repo and gs://$Bucket")
if ($answer -ne "DELETE") { Write-Output "Cancelled."; exit 1 }
foreach ($s in $schedules) {
    if (Test-Gcloud scheduler jobs describe $s --location=$Region) {
        Invoke-Gcloud scheduler jobs delete $s --location=$Region --quiet
    }
}
foreach ($j in $jobs) {
    if (Test-Gcloud run jobs describe $j --region=$Region) { Invoke-Gcloud run jobs delete $j --region=$Region --quiet }
}
foreach ($sub in $subs) {
    if (Test-Gcloud pubsub subscriptions describe $sub) { Invoke-Gcloud pubsub subscriptions delete $sub --quiet }
}
foreach ($t in @($Topic, $EiaTopic)) {
    if (Test-Gcloud pubsub topics describe $t) { Invoke-Gcloud pubsub topics delete $t --quiet }
}
foreach ($sec in $secrets) {
    if (Test-Gcloud secrets describe $sec) { Invoke-Gcloud secrets delete $sec --quiet }
}
if (Test-Gcloud sql instances describe $sqlInstance) { Invoke-Gcloud sql instances delete $sqlInstance --quiet }
Invoke-Gcloud storage rm --recursive "gs://$Bucket"
Invoke-Gcloud artifacts repositories delete $ArRepo --location=$Region --quiet
if (Test-Gcloud iam workload-identity-pools describe github --location=global) {
    Invoke-Gcloud iam workload-identity-pools delete github --location=global --quiet
}
Write-Output "Deleted. Also: databricks bundle destroy -p $DatabricksProfile; revoke the Databricks token"
Write-Output "(databricks tokens list); run models/snowflake/99_teardown.sql. Then check the Billing page."
Write-Output "Deleting the whole project instead: gcloud projects delete $Project"
