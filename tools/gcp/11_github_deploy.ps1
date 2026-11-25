# Step 11: let GitHub Actions deploy without a key file (Workload Identity Federation).
#   powershell -ExecutionPolicy Bypass -File tools\gcp\11_github_deploy.ps1 [-Repo owner/name]
# Creates (idempotently): pool `github`, OIDC provider `gridwatch-repo` restricted to one
# repository, service account gridwatch-deployer with the smallest roles that can build the
# image and update the Cloud Run jobs. Then sets the three repository variables with `gh`.
# Cost: free (IAM, WIF and service accounts have no charge).
param([string]$Repo = "ZihaoPeng35/gridwatch")
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
Invoke-Gcloud config set project $Project
$number = (& gcloud projects describe $Project --format="value(projectNumber)")
$pool = "github"
$provider = "gridwatch-repo"
$sa = "gridwatch-deployer"
$saEmail = "$sa@$Project.iam.gserviceaccount.com"

if (-not (Test-Gcloud iam workload-identity-pools describe $pool --location=global)) {
    Invoke-Gcloud iam workload-identity-pools create $pool --location=global `
        --display-name="GitHub Actions"
}
if (-not (Test-Gcloud iam workload-identity-pools providers describe $provider `
        --workload-identity-pool=$pool --location=global)) {
    # attribute-condition: tokens from any other repository are rejected by Google.
    Invoke-Gcloud iam workload-identity-pools providers create-oidc $provider `
        --workload-identity-pool=$pool --location=global `
        --issuer-uri="https://token.actions.githubusercontent.com" `
        --attribute-mapping="google.subject=assertion.sub,attribute.repository=assertion.repository,attribute.ref=assertion.ref" `
        --attribute-condition="assertion.repository == '$Repo'"
}
if (-not (Test-Gcloud iam service-accounts describe $saEmail)) {
    Invoke-Gcloud iam service-accounts create $sa --display-name="GridWatch GitHub deployer"
}
$principal = "principalSet://iam.googleapis.com/projects/$number/locations/global/workloadIdentityPools/$pool/attribute.repository/$Repo"
Invoke-Gcloud iam service-accounts add-iam-policy-binding $saEmail `
    --role="roles/iam.workloadIdentityUser" --member=$principal

foreach ($role in @("roles/cloudbuild.builds.editor", "roles/run.developer",
        "roles/artifactregistry.writer", "roles/serviceusage.serviceUsageConsumer",
        "roles/logging.viewer",
        # gcloud builds submit lists the project's buckets to check that the default source
        # bucket is ours; bucketViewer sees bucket metadata only, never objects.
        "roles/storage.bucketViewer")) {
    Invoke-Gcloud projects add-iam-policy-binding $Project --member="serviceAccount:$saEmail" `
        --role=$role --condition=None | Out-Null
}
# Cloud Build source uploads: admin on the build-source bucket only, not on project storage.
Invoke-Gcloud storage buckets add-iam-policy-binding "gs://${Project}_cloudbuild" `
    --member="serviceAccount:$saEmail" --role="roles/storage.admin" | Out-Null
# Cloud Build runs the build as the Compute Engine default account: actAs on that one only.
Invoke-Gcloud iam service-accounts add-iam-policy-binding `
    "$number-compute@developer.gserviceaccount.com" `
    --role="roles/iam.serviceAccountUser" --member="serviceAccount:$saEmail" | Out-Null
# Updating a job that runs as gridwatch-poller requires actAs on that account only.
Invoke-Gcloud iam service-accounts add-iam-policy-binding `
    "$PollerSA@$Project.iam.gserviceaccount.com" `
    --role="roles/iam.serviceAccountUser" --member="serviceAccount:$saEmail" | Out-Null

$providerName = "projects/$number/locations/global/workloadIdentityPools/$pool/providers/$provider"
& gh variable set GCP_PROJECT --repo $Repo --body $Project
& gh variable set GCP_WIF_PROVIDER --repo $Repo --body $providerName
& gh variable set GCP_DEPLOY_SA --repo $Repo --body $saEmail
Write-Output "Step 11 done. Pushes to main that pass CI now rebuild the image and update the jobs."
