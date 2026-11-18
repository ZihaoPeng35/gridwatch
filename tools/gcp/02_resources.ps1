# Step 2: bucket, Pub/Sub, service accounts with least-privilege IAM, image registry.
# Safe to re-run: every create is guarded by an existence check.
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

# --- GCS landing bucket: uniform access, no public access, auto-delete after 30 days
#     (a cost guard: nothing lives past the course even if teardown is forgotten).
if (-not (Test-Gcloud storage buckets describe "gs://$Bucket")) {
    Invoke-Gcloud storage buckets create "gs://$Bucket" --location=$Region `
        --uniform-bucket-level-access --public-access-prevention
} else { Write-Output "Bucket gs://$Bucket exists" }
$lifecycle = Join-Path $env:TEMP "gridwatch-lifecycle.json"
'{"rule":[{"action":{"type":"Delete"},"condition":{"age":30}}]}' | Out-File -Encoding ascii $lifecycle
Invoke-Gcloud storage buckets update "gs://$Bucket" --lifecycle-file=$lifecycle

# --- Pub/Sub: one topic for NYISO file events, one pull subscription to inspect them
if (-not (Test-Gcloud pubsub topics describe $Topic)) {
    Invoke-Gcloud pubsub topics create $Topic
} else { Write-Output "Topic $Topic exists" }
if (-not (Test-Gcloud pubsub subscriptions describe $Subscription)) {
    Invoke-Gcloud pubsub subscriptions create $Subscription --topic=$Topic `
        --message-retention-duration=7d --ack-deadline=60
} else { Write-Output "Subscription $Subscription exists" }

# --- Service accounts
$newSA = $false
foreach ($sa in @($PollerSA, $SchedulerSA)) {
    if (-not (Test-Gcloud iam service-accounts describe "$sa@$Project.iam.gserviceaccount.com")) {
        Invoke-Gcloud iam service-accounts create $sa --display-name="GridWatch $sa"
        $newSA = $true
    } else { Write-Output "Service account $sa exists" }
}
# New service accounts take up to ~1 min to become visible to IAM ("does not exist" otherwise).
if ($newSA) { Write-Output "Waiting 60s for IAM to see the new service accounts"; Start-Sleep 60 }
$pollerEmail = "$PollerSA@$Project.iam.gserviceaccount.com"

# Poller may read/write objects in this one bucket and publish to this one topic. Nothing else.
Invoke-Gcloud storage buckets add-iam-policy-binding "gs://$Bucket" `
    --member="serviceAccount:$pollerEmail" --role="roles/storage.objectUser"
Invoke-Gcloud pubsub topics add-iam-policy-binding $Topic `
    --member="serviceAccount:$pollerEmail" --role="roles/pubsub.publisher"

# --- Artifact Registry for the poller image
if (-not (Test-Gcloud artifacts repositories describe $ArRepo --location=$Region)) {
    Invoke-Gcloud artifacts repositories create $ArRepo --repository-format=docker `
        --location=$Region --description="GridWatch images"
} else { Write-Output "Artifact Registry repo $ArRepo exists" }
Write-Output "Step 2 done."
