# Step 9: volume-sync, the Cloud Run job that delivers landed files from GCS into the Databricks
# Volume (driven by Pub/Sub file events) and copies Gold exports back to GCS for Snowflake.
# Prereqs: 08_databricks_token.ps1 stored the token; the image was built by 03_deploy.ps1.
#   powershell -ExecutionPolicy Bypass -File tools\gcp\09_volume_sync.ps1 [-Tag <image tag>] [-Backfill]
# -Backfill: after deploying, run once over all of bronze/normalized/ (the files that landed
# before the subscriptions existed). Safe to re-run: everything is create-only.
param([string]$Tag, [switch]$Backfill)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$root = Resolve-Path "$PSScriptRoot\..\.."
if (-not $Tag) { $Tag = (git -C $root rev-parse --short HEAD) }
$ref = "${Image}:$Tag"
$pollerEmail = "$PollerSA@$Project.iam.gserviceaccount.com"
$schedEmail = "$SchedulerSA@$Project.iam.gserviceaccount.com"
$SyncJob = "volume-sync"
$SyncSchedule = "volume-sync-every-5-min"
$volumeRoot = "/Volumes/workspace/gridwatch_bronze/landing"

# One delivery subscription per topic, separate from the *-audit ones kept for evidence.
$subs = @()
foreach ($t in @($Topic, $EiaTopic)) {
    $sub = "$t-volume-sync"
    if (-not (Test-Gcloud pubsub subscriptions describe $sub)) {
        Invoke-Gcloud pubsub subscriptions create $sub --topic=$t `
            --message-retention-duration=7d --ack-deadline=120
    }
    Invoke-Gcloud pubsub subscriptions add-iam-policy-binding $sub `
        --member="serviceAccount:$pollerEmail" --role="roles/pubsub.subscriber"
    $subs += "projects/$Project/subscriptions/$sub"
}

# Comma-separated values go through a custom delimiter (^@^) so gcloud keeps them intact.
$envVars = "^@^GRIDWATCH_GCS_BUCKET=$Bucket@GRIDWATCH_VOLUME_ROOT=$volumeRoot" +
    "@GRIDWATCH_SYNC_SUBSCRIPTIONS=$($subs -join ',')" +
    "@GRIDWATCH_SYNC_RECONCILE=live,bronze/history/,reference/" +
    "@GRIDWATCH_SYNC_RECONCILE_WINDOW=5@GRIDWATCH_SYNC_EXPORT=exports/" +
    "@DATABRICKS_HOST=$DatabricksHost"
Invoke-Gcloud run jobs deploy $SyncJob --image=$ref --region=$Region `
    --service-account=$pollerEmail --set-env-vars=$envVars `
    --set-secrets="DATABRICKS_TOKEN=databricks-token:latest" `
    --command=python --args="-m,ingest.volume_sync" `
    --tasks=1 --max-retries=1 --task-timeout=3600s --cpu=1 --memory=1Gi

if ($Backfill) {
    Write-Output "One-off: copy everything under bronze/normalized/ into the Volume"
    Invoke-Gcloud run jobs execute $SyncJob --region=$Region --wait `
        --args="-m,ingest.volume_sync,--reconcile,bronze/normalized/,--reconcile-window,60"
} else {
    Invoke-Gcloud run jobs execute $SyncJob --region=$Region --wait
}

Invoke-Gcloud run jobs add-iam-policy-binding $SyncJob --region=$Region `
    --member="serviceAccount:$schedEmail" --role="roles/run.invoker"
$uri = "https://run.googleapis.com/v2/projects/$Project/locations/$Region/jobs/${SyncJob}:run"
if (-not (Test-Gcloud scheduler jobs describe $SyncSchedule --location=$Region)) {
    # Minute 2 of every 5: two minutes after the NYISO poller has landed and published.
    Invoke-Gcloud scheduler jobs create http $SyncSchedule --location=$Region `
        --schedule="2-59/5 * * * *" --time-zone="Etc/UTC" --uri=$uri --http-method=POST `
        --oauth-service-account-email=$schedEmail --attempt-deadline=60s
} else { Invoke-Gcloud scheduler jobs resume $SyncSchedule --location=$Region }
Write-Output "Step 9 done. $SyncJob runs every 5 minutes (minute 2) and delivers into $volumeRoot."
