# Step 4: EIA-930 stream. Same image as the NYISO job, different entrypoint, hourly.
# Prereq: tools\gcp\set_eia_key.ps1 has stored the key. Safe to re-run.
param([string]$Tag)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$root = Resolve-Path "$PSScriptRoot\..\.."
if (-not $Tag) { $Tag = (git -C $root rev-parse --short HEAD) }
$ref = "${Image}:$Tag"
$pollerEmail = "$PollerSA@$Project.iam.gserviceaccount.com"
$schedEmail = "$SchedulerSA@$Project.iam.gserviceaccount.com"

if (-not (Test-Gcloud pubsub topics describe $EiaTopic)) { Invoke-Gcloud pubsub topics create $EiaTopic }
if (-not (Test-Gcloud pubsub subscriptions describe $EiaSubscription)) {
    Invoke-Gcloud pubsub subscriptions create $EiaSubscription --topic=$EiaTopic `
        --message-retention-duration=7d --ack-deadline=60
}
Invoke-Gcloud pubsub topics add-iam-policy-binding $EiaTopic `
    --member="serviceAccount:$pollerEmail" --role="roles/pubsub.publisher"
# The poller may read this one secret, nothing else in Secret Manager.
Invoke-Gcloud secrets add-iam-policy-binding $EiaSecret `
    --member="serviceAccount:$pollerEmail" --role="roles/secretmanager.secretAccessor"

$envVars = "GRIDWATCH_SINK=gcs:$Bucket,GRIDWATCH_EIA_TOPIC=projects/$Project/topics/$EiaTopic"
Invoke-Gcloud run jobs deploy $EiaJob --image=$ref --region=$Region `
    --service-account=$pollerEmail --set-env-vars=$envVars `
    --set-secrets="EIA_API_KEY=${EiaSecret}:latest" `
    --command=python --args="-m,ingest.eia_poller" `
    --tasks=1 --max-retries=1 --task-timeout=300s --cpu=1 --memory=512Mi
Invoke-Gcloud run jobs execute $EiaJob --region=$Region --wait

Invoke-Gcloud run jobs add-iam-policy-binding $EiaJob --region=$Region `
    --member="serviceAccount:$schedEmail" --role="roles/run.invoker"
$uri = "https://run.googleapis.com/v2/projects/$Project/locations/$Region/jobs/${EiaJob}:run"
if (-not (Test-Gcloud scheduler jobs describe $EiaSchedule --location=$Region)) {
    # Minute 20: EIA posts the previous hour's values some minutes after the hour.
    Invoke-Gcloud scheduler jobs create http $EiaSchedule --location=$Region `
        --schedule="20 * * * *" --time-zone="Etc/UTC" --uri=$uri --http-method=POST `
        --oauth-service-account-email=$schedEmail --attempt-deadline=60s
} else { Invoke-Gcloud scheduler jobs resume $EiaSchedule --location=$Region }
Write-Output "Step 4 done. $EiaJob runs hourly at :20 UTC."
