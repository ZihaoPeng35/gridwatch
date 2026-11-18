# Teardown. Default: PAUSE only (stops all compute, keeps data and config).
#   powershell -File tools\gcp\99_teardown.ps1            # pause scheduler (no more runs)
#   powershell -File tools\gcp\99_teardown.ps1 -Delete    # delete job, scheduler, topic, sub, bucket
# Deleting asks for confirmation; export docs/evidence first.
param([switch]$Delete)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

if (Test-Gcloud scheduler jobs describe $Schedule --location=$Region) {
    Invoke-Gcloud scheduler jobs pause $Schedule --location=$Region
    Write-Output "Paused scheduler $Schedule"
}
if (-not $Delete) { Write-Output "Paused only. Re-run with -Delete to remove resources."; exit 0 }

$answer = Read-Host "Type DELETE to remove the job, scheduler, Pub/Sub and gs://$Bucket"
if ($answer -ne "DELETE") { Write-Output "Cancelled."; exit 1 }
Invoke-Gcloud scheduler jobs delete $Schedule --location=$Region --quiet
Invoke-Gcloud run jobs delete $Job --region=$Region --quiet
Invoke-Gcloud pubsub subscriptions delete $Subscription --quiet
Invoke-Gcloud pubsub topics delete $Topic --quiet
Invoke-Gcloud storage rm --recursive "gs://$Bucket"
Invoke-Gcloud artifacts repositories delete $ArRepo --location=$Region --quiet
Write-Output "Deleted. Check the Billing page; deleting the whole project is: gcloud projects delete $Project"
