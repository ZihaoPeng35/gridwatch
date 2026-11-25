# Create a Databricks personal access token for the volume-sync Cloud Run job and store it in
# Secret Manager. The token goes from the Databricks CLI straight into Secret Manager through a
# temp file that is deleted at once: it is never printed, logged or put into git.
#   powershell -ExecutionPolicy Bypass -File tools\gcp\08_databricks_token.ps1 [-Days 30]
# Re-running adds a new secret version (rotation); revoke old tokens with `databricks tokens list`.
param([int]$Days = 30)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$secret = "databricks-token"

$json = & databricks tokens create --comment "gridwatch volume-sync (Cloud Run)" `
    --lifetime-seconds ($Days * 86400) -p $DatabricksProfile -o json
if ($LASTEXITCODE -ne 0) { throw "databricks tokens create failed" }
$tmp = New-TemporaryFile
try {
    $token = ($json | ConvertFrom-Json).token_value
    if (-not $token) { throw "no token_value in the CLI response" }
    [System.IO.File]::WriteAllText($tmp, $token)  # no trailing newline
    if (-not (Test-Gcloud secrets describe $secret)) {
        # UChicago org policy (gcp.resourceLocations) forbids "global"; pin the secret to our region.
        Invoke-Gcloud secrets create $secret --replication-policy=user-managed --locations=$Region
    }
    Invoke-Gcloud secrets versions add $secret --data-file=$tmp
} finally {
    Remove-Item $tmp -Force -ErrorAction SilentlyContinue
    Remove-Variable token, json -ErrorAction SilentlyContinue
}
Invoke-Gcloud secrets add-iam-policy-binding $secret `
    --member="serviceAccount:$PollerSA@$Project.iam.gserviceaccount.com" `
    --role="roles/secretmanager.secretAccessor"
Write-Output "Stored a $Days-day Databricks token in secret '$secret' (value not shown)."
