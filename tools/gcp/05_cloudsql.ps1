# Step 5: Cloud SQL (PostgreSQL 16) operational store for the ref schema (stage 3).
# Safe to re-run: every create is guarded by an existence check.
#   powershell -ExecutionPolicy Bypass -File tools\gcp\05_cloudsql.ps1
#
# Cost (billed against the free-trial credit; there is no always-free Cloud SQL tier):
#   db-f1-micro shared core, 10 GB SSD, zonal, no backups  ~ USD 9-11 per month while RUNNING.
#   Stopped (activation policy NEVER): only storage, ~ USD 1.70 per month. Stop it when idle.
#
# Access: public IP with NO authorized networks, and only connections that present a Cloud SQL
# client certificate are accepted. In practice that means the Cloud SQL Python Connector
# (GRIDWATCH_PG_INSTANCE) or the Cloud SQL Auth Proxy, both authorized through IAM. Nothing on
# the internet can reach the port directly.
#
# Password: taken from $env:GRIDWATCH_PG_PASSWORD, else the latest version of the secret
# cloudsql-gridwatch-password, else generated. It is stored in Secret Manager (us-central1,
# user-managed replication: the org policy forbids "global") and never printed or written to disk.
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

$SqlInstance = "gridwatch-ref"
$SqlDatabase = "gridwatch"
$SqlUser     = "gridwatch"
$SqlSecret   = "cloudsql-gridwatch-password"

Invoke-Gcloud services enable sqladmin.googleapis.com secretmanager.googleapis.com

# --- Instance (takes ~5-10 minutes the first time)
if (-not (Test-Gcloud sql instances describe $SqlInstance)) {
    Invoke-Gcloud sql instances create $SqlInstance `
        --database-version=POSTGRES_16 `
        --edition=ENTERPRISE `
        --tier=db-f1-micro `
        --region=$Region `
        --availability-type=zonal `
        --storage-type=SSD `
        --storage-size=10GB `
        --no-storage-auto-increase `
        --no-backup `
        --ssl-mode=TRUSTED_CLIENT_CERTIFICATE_REQUIRED
} else { Write-Output "Cloud SQL instance $SqlInstance exists" }

# --- Database
$dbs = & gcloud sql databases list --instance=$SqlInstance --format="value(name)"
if ($LASTEXITCODE -ne 0) { throw "listing databases failed" }
if (-not ($dbs -contains $SqlDatabase)) {
    Invoke-Gcloud sql databases create $SqlDatabase --instance=$SqlInstance
} else { Write-Output "Database $SqlDatabase exists" }

# --- Password: env var > existing secret > generated
$password = $env:GRIDWATCH_PG_PASSWORD
$secretExists = Test-Gcloud secrets describe $SqlSecret
if (-not $password -and $secretExists) {
    $ErrorActionPreference = "Continue"
    $password = (& gcloud secrets versions access latest --secret=$SqlSecret 2>$null) -join ""
    $ErrorActionPreference = "Stop"
}
$newPassword = $false
if (-not $password) {
    $bytes = New-Object byte[] 24
    [System.Security.Cryptography.RandomNumberGenerator]::Create().GetBytes($bytes)
    # URL-safe so it also works inside a GRIDWATCH_PG_DSN
    $password = [Convert]::ToBase64String($bytes).TrimEnd("=").Replace("+", "-").Replace("/", "_")
    $newPassword = $true
}
if (-not $secretExists) {
    Invoke-Gcloud secrets create $SqlSecret --replication-policy=user-managed --locations=$Region
}
$current = ""
if ($secretExists -and -not $newPassword) {
    $ErrorActionPreference = "Continue"
    $current = (& gcloud secrets versions access latest --secret=$SqlSecret 2>$null) -join ""
    $ErrorActionPreference = "Stop"
}
if ($current -ne $password) {
    # stdin, not an argument: arguments show up in process listings and shell history.
    $password | & gcloud secrets versions add $SqlSecret --data-file=-
    if ($LASTEXITCODE -ne 0) { throw "adding secret version failed" }
    Write-Output "Stored a new version of secret $SqlSecret"
}

# --- User (gcloud only accepts the password as an argument; it is not echoed by this script)
$users = & gcloud sql users list --instance=$SqlInstance --format="value(name)"
if ($LASTEXITCODE -ne 0) { throw "listing users failed" }
if (-not ($users -contains $SqlUser)) {
    Invoke-Gcloud sql users create $SqlUser --instance=$SqlInstance --password=$password
} else {
    Invoke-Gcloud sql users set-password $SqlUser --instance=$SqlInstance --password=$password
}
Remove-Variable password, current -ErrorAction SilentlyContinue

$conn = & gcloud sql instances describe $SqlInstance --format="value(connectionName)"
Write-Output ""
Write-Output "Step 5 done. Connection name: $conn"
Write-Output "Load the reference data from this laptop (uses your gcloud ADC):"
Write-Output "  `$env:GRIDWATCH_PG_INSTANCE = '$conn'"
Write-Output "  `$env:GRIDWATCH_PG_PASSWORD = (gcloud secrets versions access latest --secret=$SqlSecret)"
Write-Output "  .venv\Scripts\python.exe -m models.cloudsql.load_reference --apply-ddl"
Write-Output "  .venv\Scripts\python.exe -m models.cloudsql.export_reference --sink gcs:$Bucket"
Write-Output "Stop when idle (storage is still billed):"
Write-Output "  gcloud sql instances patch $SqlInstance --activation-policy=NEVER"
Write-Output "Start again:"
Write-Output "  gcloud sql instances patch $SqlInstance --activation-policy=ALWAYS"
