# Step 7: let Snowflake's storage integration read the landing bucket (read-only).
#
# Get the service account first, in Snowflake (after models/snowflake/01_integration.sql):
#   DESC STORAGE INTEGRATION GRIDWATCH_GCS;   -> STORAGE_GCP_SERVICE_ACCOUNT
# Then:
#   powershell -File tools\gcp\07_snowflake_gcs_grant.ps1 -ServiceAccount <that address>
#
# Grants, on this one bucket only:
#   roles/storage.objectViewer       storage.objects.get / list (read the files)
#   roles/storage.legacyBucketReader storage.buckets.get (Snowflake checks the bucket on LIST/COPY)
# Nothing is created and nothing costs money. Snowflake can only reach exports/ and reference/,
# because STORAGE_ALLOWED_LOCATIONS restricts the integration on the Snowflake side.
# Safe to re-run: adding an existing binding is a no-op.
param(
    [Parameter(Mandatory = $true)][string]$ServiceAccount,
    [switch]$SkipBucketReader,
    [switch]$Remove
)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"

if ($ServiceAccount -notmatch '^[a-z0-9-]+@[a-z0-9-]+\.iam\.gserviceaccount\.com$') {
    throw "ServiceAccount '$ServiceAccount' does not look like a GCP service account address"
}
Invoke-Gcloud config set project $Project

$member = "serviceAccount:$ServiceAccount"
$roles = @("roles/storage.objectViewer")
if (-not $SkipBucketReader) { $roles += "roles/storage.legacyBucketReader" }

foreach ($role in $roles) {
    if ($Remove) {
        Write-Output "Removing $role for $ServiceAccount on gs://$Bucket"
        Invoke-Gcloud storage buckets remove-iam-policy-binding "gs://$Bucket" `
            --member=$member --role=$role
    } else {
        Write-Output "Granting $role to $ServiceAccount on gs://$Bucket"
        Invoke-Gcloud storage buckets add-iam-policy-binding "gs://$Bucket" `
            --member=$member --role=$role
    }
}
Write-Output "Done. Check in Snowflake: LIST @GRIDWATCH.STAGE.EXPORTS;"
