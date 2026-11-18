# Step 1: project, billing link (trial account, no upgrade), APIs. Safe to re-run.
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"

if (-not (Test-Gcloud projects describe $Project)) {
    Write-Output "Creating project $Project in folder $ParentFolder"
    Invoke-Gcloud projects create $Project --name="GridWatch" --folder=$ParentFolder
} else { Write-Output "Project $Project exists" }

Invoke-Gcloud config set project $Project
Invoke-Gcloud billing projects link $Project --billing-account=$BillingAcct

$apis = @(
    "run.googleapis.com", "cloudscheduler.googleapis.com", "pubsub.googleapis.com",
    "storage.googleapis.com", "artifactregistry.googleapis.com", "cloudbuild.googleapis.com",
    "secretmanager.googleapis.com", "logging.googleapis.com", "iam.googleapis.com"
)
Write-Output "Enabling APIs (takes ~1-2 min)"
Invoke-Gcloud services enable @apis
Write-Output "Step 1 done."
