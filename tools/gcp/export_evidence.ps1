# Export live-stream evidence from GCP into data/evidence_raw/ (gitignored), then
# summarize it into docs/evidence/ with tools/summarize_stream_evidence.py.
# Read-only: lists and reads, never modifies cloud resources (Pub/Sub pull does not ack).
param([string]$Freshness = "2d")
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
$root = Resolve-Path "$PSScriptRoot\..\.."
# Fail before writing anything: with expired credentials every gcloud call below would print an
# error and Out-File would replace the last good export with empty files.
if (-not (Test-Gcloud auth print-access-token)) {
    throw "gcloud is not authenticated (or needs reauthentication): run 'gcloud auth login' first"
}
$out = Join-Path $root "data\evidence_raw"
New-Item -ItemType Directory -Force $out | Out-Null

$filter = "resource.type=`"cloud_run_job`" AND resource.labels.job_name=`"$Job`" AND jsonPayload.event=`"nyiso_poll`""
& gcloud logging read $filter --project=$Project --freshness=$Freshness --limit=20000 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "poll_logs.json")
& gcloud run jobs executions list --job=$Job --region=$Region --project=$Project --limit=5000 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "executions.json")
$eiaFilter = "resource.type=`"cloud_run_job`" AND resource.labels.job_name=`"$EiaJob`" AND jsonPayload.event=`"eia_poll`""
& gcloud logging read $eiaFilter --project=$Project --freshness=$Freshness --limit=2000 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "eia_logs.json")
& gcloud run jobs executions list --job=$EiaJob --region=$Region --project=$Project --limit=1000 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "eia_executions.json")
$syncFilter = "resource.type=`"cloud_run_job`" AND resource.labels.job_name=`"volume-sync`" AND jsonPayload.event=`"volume_sync`""
& gcloud logging read $syncFilter --project=$Project --freshness=$Freshness --limit=5000 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "sync_logs.json")
$bfFilter = "resource.type=`"cloud_run_job`" AND resource.labels.job_name=`"backfill`" AND jsonPayload.event=`"backfill_summary`""
& gcloud logging read $bfFilter --project=$Project --freshness=30d --limit=500 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "backfill_logs.json")
& gcloud storage ls --long --recursive "gs://$Bucket/bronze/**" |
    Out-File -Encoding utf8 (Join-Path $out "objects.txt")
& gcloud pubsub subscriptions pull $Subscription --project=$Project --limit=10 --format=json |
    Out-File -Encoding utf8 (Join-Path $out "pubsub_sample.json")
& gcloud scheduler jobs describe $Schedule --location=$Region --project=$Project --format=json |
    Out-File -Encoding utf8 (Join-Path $out "scheduler.json")
Write-Output "Exported to $out"
