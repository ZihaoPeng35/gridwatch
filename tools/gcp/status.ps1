# Read-only GridWatch status: gcloud auth, scheduler states, Cloud Run executions in the last
# -Hours hours, bucket size. Run at the start of each work session:
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\gcp\status.ps1
# Output is also written to data\logs\status.txt (gitignored).
param([int]$Hours = 24)
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\config.ps1"
$root = Resolve-Path "$PSScriptRoot\..\.."
$logDir = Join-Path $root "data\logs"
New-Item -ItemType Directory -Force $logDir | Out-Null
$lines = @("=== $(Get-Date -Format s) GridWatch status (last $Hours h)")
$tok = & gcloud auth print-access-token 2>&1
if ($LASTEXITCODE -ne 0) {
    $lines += "AUTH EXPIRED: run 'gcloud auth login' in this terminal, then re-run this script"
    $lines | Tee-Object -FilePath (Join-Path $logDir "status.txt")
    exit 1
}
foreach ($s in @($Schedule, $EiaSchedule)) {
    $st = & gcloud scheduler jobs describe $s --location=$Region --project=$Project `
        --format="value(state,lastAttemptTime)" 2>&1
    $lines += "scheduler $s : $st"
}
$cut = (Get-Date).ToUniversalTime().AddHours(-$Hours).ToString("yyyy-MM-ddTHH:mm:ss")
foreach ($s in @("volume-sync-every-5-min")) {
    $st = & gcloud scheduler jobs describe $s --location=$Region --project=$Project `
        --format="value(state,lastAttemptTime)" 2>$null
    if ($st) { $lines += "scheduler $s : $st" }
}
foreach ($j in @($Job, $EiaJob, "volume-sync")) {
    $ex = & gcloud run jobs executions list --job=$j --region=$Region --project=$Project --limit=500 `
        --format="value(metadata.creationTimestamp,status.succeededCount,status.failedCount)" 2>&1
    $rows = @($ex | Where-Object { $_ -match '^\d{4}-' -and $_ -ge $cut })
    $failed = @($rows | Where-Object { ($_ -split "\s+")[2] -match '^[1-9]' })
    $newest = ($rows | Select-Object -First 1)
    $lines += "job $j : executions=$($rows.Count) failed=$($failed.Count) newest=$newest"
}
# Backfill executions: running / succeeded / failed tasks per execution.
$bf = & gcloud run jobs executions list --job=backfill --region=$Region --project=$Project --limit=10 `
    --format="value(metadata.name,metadata.creationTimestamp,status.runningCount,status.succeededCount,status.failedCount,status.completionTime)" 2>$null
foreach ($row in @($bf)) { if ($row) { $lines += "backfill $row" } }
$lines += "bucket: $(& gcloud storage du -s "gs://$Bucket" --project=$Project 2>&1)"
$lines | Tee-Object -FilePath (Join-Path $logDir "status.txt")
