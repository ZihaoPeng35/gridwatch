# Teardown. Default: PAUSE only (stops all compute, keeps data and config).
#   powershell -File tools\gcp\99_teardown.ps1 -DryRun           # what pausing would change
#   powershell -File tools\gcp\99_teardown.ps1                   # pause schedulers, stop Cloud SQL,
#                                                                # pause the Databricks stream schedule,
#                                                                # suspend the Snowflake task + warehouse
#   powershell -File tools\gcp\99_teardown.ps1 -Delete -DryRun   # list every resource -Delete removes
#   powershell -File tools\gcp\99_teardown.ps1 -Delete           # pause, then delete (asks first)
# Export the evidence first: tools\gcp\export_evidence.ps1, tools/export_lake_evidence.py,
# tools/export_warehouse_evidence.py, tools/reconcile.py.
param([switch]$Delete, [switch]$DryRun, [switch]$SkipSnowflake)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
$root = Resolve-Path "$PSScriptRoot\..\.."
if (-not (Test-Gcloud auth print-access-token)) {
    throw "gcloud is not authenticated (or needs reauthentication): run 'gcloud auth login' first"
}
Invoke-Gcloud config set project $Project
$schedules = @($Schedule, $EiaSchedule, "volume-sync-every-5-min")
$jobs = @($Job, $EiaJob, "volume-sync", "backfill")
$subs = @($Subscription, $EiaSubscription, "$Topic-volume-sync", "$EiaTopic-volume-sync")
$secrets = @($EiaSecret, "databricks-token", "cloudsql-gridwatch-password")
$sqlInstance = "gridwatch-ref"
$python = Join-Path $root ".venv\Scripts\python.exe"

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
    } else { Write-Output "Scheduler $s not found" }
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
    Step "pause the Databricks gridwatch-stream schedule (bundle deploy, stream_pause=PAUSED)" {
        Push-Location $root
        try {
            & databricks bundle deploy -p $DatabricksProfile --var stream_pause=PAUSED
            if ($LASTEXITCODE -ne 0) { throw "databricks bundle deploy failed" }
        } finally { Pop-Location }
    }
} else { Write-Output "Databricks CLI not found: pause gridwatch-stream in the Jobs UI" }
if (-not $SkipSnowflake) {
    if (Test-Path $python) {
        Step "suspend the Snowflake load task and warehouse (models/snowflake/99_teardown.sql)" {
            Push-Location $root
            try {
                & $python -m models.snowflake.deploy apply --files 99
                if ($LASTEXITCODE -ne 0) { throw "Snowflake teardown (99_teardown.sql) failed" }
            } finally { Pop-Location }
        }
    } else { Write-Output "No .venv: run python models/snowflake/deploy.py apply --files 99" }
}
if (-not $Delete) {
    Write-Output "Paused only. Re-run with -Delete (and -DryRun first) to remove resources."
    exit 0
}

# --- Delete. One table drives both the dry run and the real thing, so they cannot drift apart.
$projectNumber = & gcloud projects describe $Project --format="value(projectNumber)"
if (-not $projectNumber) { throw "could not read the project number of $Project" }
function Target([string]$what, [string[]]$describe, [string[]]$remove) {
    [pscustomobject]@{ What = $what; Describe = $describe; Remove = $remove }
}
$targets = @(
    foreach ($s in $schedules) {
        Target "Cloud Scheduler job $s" @("scheduler", "jobs", "describe", $s, "--location=$Region") `
            @("scheduler", "jobs", "delete", $s, "--location=$Region", "--quiet")
    }
    foreach ($j in $jobs) {
        Target "Cloud Run job $j" @("run", "jobs", "describe", $j, "--region=$Region") `
            @("run", "jobs", "delete", $j, "--region=$Region", "--quiet")
    }
    foreach ($sub in $subs) {
        Target "Pub/Sub subscription $sub" @("pubsub", "subscriptions", "describe", $sub) `
            @("pubsub", "subscriptions", "delete", $sub, "--quiet")
    }
    foreach ($t in @($Topic, $EiaTopic)) {
        Target "Pub/Sub topic $t" @("pubsub", "topics", "describe", $t) @("pubsub", "topics", "delete", $t, "--quiet")
    }
    foreach ($sec in $secrets) {
        Target "secret $sec" @("secrets", "describe", $sec) @("secrets", "delete", $sec, "--quiet")
    }
    Target "Cloud SQL instance $sqlInstance" @("sql", "instances", "describe", $sqlInstance) `
        @("sql", "instances", "delete", $sqlInstance, "--quiet")
    Target "bucket gs://$Bucket and everything in it" @("storage", "buckets", "describe", "gs://$Bucket") `
        @("storage", "rm", "--recursive", "gs://$Bucket")
    # Created by `gcloud builds submit` (the GitHub deploy), not by our scripts: build sources
    # and build logs. Found by a project inventory on Nov 26.
    foreach ($b in @("${Project}_cloudbuild", "$projectNumber-$Region-cloudbuild-logs")) {
        Target "Cloud Build bucket gs://$b" @("storage", "buckets", "describe", "gs://$b") `
            @("storage", "rm", "--recursive", "gs://$b")
    }
    Target "Artifact Registry repo $ArRepo" @("artifacts", "repositories", "describe", $ArRepo, "--location=$Region") `
        @("artifacts", "repositories", "delete", $ArRepo, "--location=$Region", "--quiet")
    Target "Workload Identity pool github" @("iam", "workload-identity-pools", "describe", "github", "--location=global") `
        @("iam", "workload-identity-pools", "delete", "github", "--location=global", "--quiet")
)
$present = @(foreach ($t in $targets) { $d = $t.Describe; if (Test-Gcloud @d) { $t } })
$absent = @($targets | Where-Object { $present -notcontains $_ })
foreach ($t in $absent) { Write-Output "Not found (nothing to delete): $($t.What)" }
if ($DryRun) {
    foreach ($t in $present) { Write-Output "DRY RUN: would delete $($t.What)" }
    Write-Output "DRY RUN: $($present.Count) resources would be deleted. Not touched: service accounts (free),"
    Write-Output "the project itself, Databricks (bundle destroy) and Snowflake (99_teardown.sql DROP section)."
    exit 0
}
$answer = Read-Host "Type DELETE to remove the $($present.Count) resources listed by -DryRun"
if ($answer -ne "DELETE") { Write-Output "Cancelled."; exit 1 }
foreach ($t in $present) { $r = $t.Remove; Invoke-Gcloud @r; Write-Output "Deleted: $($t.What)" }
Write-Output "Deleted. Also: databricks bundle destroy -p $DatabricksProfile; revoke the Databricks token"
Write-Output "(databricks tokens list); the DROP section of models/snowflake/99_teardown.sql. Then check Billing."
Write-Output "Deleting the whole project instead: gcloud projects delete $Project"
