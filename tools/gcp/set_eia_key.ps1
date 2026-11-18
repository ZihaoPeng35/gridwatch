# Store the EIA API key in Secret Manager. Run this yourself in a terminal:
#   powershell -ExecutionPolicy Bypass -File tools\gcp\set_eia_key.ps1
# The key is typed (hidden) and sent straight to Secret Manager: never echoed, written
# to a file, or put into git. Re-running adds a new secret version (key rotation).
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project

$secure = Read-Host "Paste the EIA API key (input hidden)" -AsSecureString
$bstr = [Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)
try {
    $plain = [Runtime.InteropServices.Marshal]::PtrToStringBSTR($bstr)
    if (-not $plain) { throw "empty key" }
    if (-not (Test-Gcloud secrets describe $EiaSecret)) {
        # UChicago org policy (gcp.resourceLocations) forbids "global"; pin the secret to our region.
        Invoke-Gcloud secrets create $EiaSecret --replication-policy=user-managed --locations=$Region
    }
    # stdin, not an argument: arguments show up in process listings and shell history.
    $plain | & gcloud secrets versions add $EiaSecret --data-file=-
    if ($LASTEXITCODE -ne 0) { throw "adding secret version failed" }
} finally {
    [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($bstr)
    Remove-Variable plain -ErrorAction SilentlyContinue
}
Write-Output "Stored a new version of secret $EiaSecret."
