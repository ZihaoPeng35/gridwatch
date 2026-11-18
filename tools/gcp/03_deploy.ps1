# Step 3: build the image in Cloud Build, deploy the Cloud Run job, run it once, schedule it.
# Re-run after code changes: builds a new image tag and updates the job in place.
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

$root = Resolve-Path "$PSScriptRoot\..\.."
$tag = (git -C $root rev-parse --short HEAD)
if (git -C $root status --porcelain) { $tag = "$tag-dirty" }
$ref = "${Image}:$tag"

Write-Output "Building $ref with Cloud Build (~2-3 min)"
Invoke-Gcloud builds submit $root --tag=$ref --region=$Region

$pollerEmail = "$PollerSA@$Project.iam.gserviceaccount.com"
$envVars = "GRIDWATCH_SINK=gcs:$Bucket,GRIDWATCH_TOPIC=projects/$Project/topics/$Topic"
Invoke-Gcloud run jobs deploy $Job --image=$ref --region=$Region `
    --service-account=$pollerEmail --set-env-vars=$envVars `
    --tasks=1 --max-retries=1 --task-timeout=240s --cpu=1 --memory=512Mi

Write-Output "Running the job once and waiting for it"
Invoke-Gcloud run jobs execute $Job --region=$Region --wait

# --- Scheduler: every 5 minutes, call the Cloud Run Admin API's jobs.run as gridwatch-scheduler
$schedEmail = "$SchedulerSA@$Project.iam.gserviceaccount.com"
Invoke-Gcloud run jobs add-iam-policy-binding $Job --region=$Region `
    --member="serviceAccount:$schedEmail" --role="roles/run.invoker"
$uri = "https://run.googleapis.com/v2/projects/$Project/locations/$Region/jobs/${Job}:run"
if (-not (Test-Gcloud scheduler jobs describe $Schedule --location=$Region)) {
    Invoke-Gcloud scheduler jobs create http $Schedule --location=$Region `
        --schedule="*/5 * * * *" --time-zone="Etc/UTC" --uri=$uri --http-method=POST `
        --oauth-service-account-email=$schedEmail --attempt-deadline=60s
} else {
    Invoke-Gcloud scheduler jobs update http $Schedule --location=$Region `
        --schedule="*/5 * * * *" --uri=$uri --oauth-service-account-email=$schedEmail
    Invoke-Gcloud scheduler jobs resume $Schedule --location=$Region
}
Write-Output "Step 3 done. Image $ref is live; scheduler $Schedule runs every 5 minutes."
