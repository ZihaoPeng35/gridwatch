# Teardown. Default: PAUSE only (stops all compute, keeps data and config).
#   powershell -File tools\gcp\99_teardown.ps1            # pause both schedulers (no more runs)
#   powershell -File tools\gcp\99_teardown.ps1 -Delete    # delete jobs, schedulers, Pub/Sub, bucket
# Deleting asks for confirmation; export docs/evidence first (tools\gcp\export_evidence.ps1).
param([switch]$Delete, [switch]$DryRun)  # -DryRun: report what would be paused
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

foreach ($s in @($Schedule, $EiaSchedule)) {
    if (Test-Gcloud scheduler jobs describe $s --location=$Region) {
        $state = & gcloud scheduler jobs describe $s --location=$Region --format="value(state)"
        if ($state -eq "ENABLED" -and $DryRun) {
            Write-Output "DRY RUN: would pause scheduler $s"
        } elseif ($state -eq "ENABLED") {
            Invoke-Gcloud scheduler jobs pause $s --location=$Region
            Write-Output "Paused scheduler $s"
        } else { Write-Output "Scheduler $s already $state" }
    }
}
if ($DryRun -or -not $Delete) { Write-Output "Paused only. Re-run with -Delete to remove resources."; exit 0 }

$answer = Read-Host "Type DELETE to remove jobs, schedulers, Pub/Sub, the EIA secret and gs://$Bucket"
if ($answer -ne "DELETE") { Write-Output "Cancelled."; exit 1 }
foreach ($s in @($Schedule, $EiaSchedule)) {
    if (Test-Gcloud scheduler jobs describe $s --location=$Region) {
        Invoke-Gcloud scheduler jobs delete $s --location=$Region --quiet
    }
}
foreach ($j in @($Job, $EiaJob)) {
    if (Test-Gcloud run jobs describe $j --region=$Region) { Invoke-Gcloud run jobs delete $j --region=$Region --quiet }
}
foreach ($sub in @($Subscription, $EiaSubscription)) {
    if (Test-Gcloud pubsub subscriptions describe $sub) { Invoke-Gcloud pubsub subscriptions delete $sub --quiet }
}
foreach ($t in @($Topic, $EiaTopic)) {
    if (Test-Gcloud pubsub topics describe $t) { Invoke-Gcloud pubsub topics delete $t --quiet }
}
if (Test-Gcloud secrets describe $EiaSecret) { Invoke-Gcloud secrets delete $EiaSecret --quiet }
Invoke-Gcloud storage rm --recursive "gs://$Bucket"
Invoke-Gcloud artifacts repositories delete $ArRepo --location=$Region --quiet
Write-Output "Deleted. Check the Billing page; deleting the whole project is: gcloud projects delete $Project"
