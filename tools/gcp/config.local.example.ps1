# Copy to config.local.ps1 (gitignored) and fill in. Never commit the filled-in file.
$Project       = "<gcp-project-id>"
$ParentFolder  = "<folder-id>"               # `gcloud projects describe <an existing course project>`
$BillingAcct   = "<billing-account-id>"      # `gcloud billing accounts list` (trial account)
$DatabricksHost = "https://<workspace>.cloud.databricks.com"   # scheme + host only
$DatabricksProfile = "<databricks-cli-profile>"
