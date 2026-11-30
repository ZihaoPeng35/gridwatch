# Freeze the final deck (planned for Dec 1): export every piece of evidence, then build the deck,
# the speaker scripts and the PDF from it. Everyone then records from this one file.
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\freeze_deck.ps1              # all
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\freeze_deck.ps1 -SkipEvidence  # deck only
# Before: the Databricks catch-up run and the stream switched on (docs/plan.md), gcloud signed in.
# The two demo videos go to data\deck\demos\ (pipeline_demo.mp4, app_demo.mp4); recorded later,
# re-run with -SkipEvidence to embed them. Stops at the first failing step.
param([switch]$SkipEvidence)
$ErrorActionPreference = "Stop"
$root = (Resolve-Path "$PSScriptRoot\..").Path
$py = Join-Path $root ".venv\Scripts\python.exe"

function Invoke-Step([string]$what, [scriptblock]$do) {
    Write-Output "== $what"
    $global:LASTEXITCODE = 0
    & $do
    if ($LASTEXITCODE -ne 0) { throw "$what failed (exit code $LASTEXITCODE)" }
}

Push-Location $root
try {
    if (-not $SkipEvidence) {
        Invoke-Step "GCP stream evidence (30 days)" {
            & (Join-Path $PSScriptRoot "gcp\export_evidence.ps1") -Freshness 30d
        }
        Invoke-Step "Stream summary -> docs\evidence\final" {
            $env:GRIDWATCH_EVIDENCE_DIR = "final"
            try { & $py tools\summarize_stream_evidence.py } finally { Remove-Item Env:GRIDWATCH_EVIDENCE_DIR }
        }
        Invoke-Step "Lake evidence (Databricks SQL)" { & $py tools\export_lake_evidence.py }
        Invoke-Step "Warehouse evidence (Snowflake)" { & $py tools\export_warehouse_evidence.py }
        Invoke-Step "Reconciliation" { & $py tools\reconcile.py }
        Invoke-Step "Numbers check (Snowflake vs Databricks Gold)" { & $py tools\check_numbers.py }
    }
    Invoke-Step "Deck and speaker scripts" { & $py tools\build_final_deck.py }
    Invoke-Step "Demo videos play automatically" {
        & (Join-Path $PSScriptRoot "deck_autoplay.ps1") docs\checkin\final\GridWatch_Final.pptx
    }
    Invoke-Step "PDF and slide images" {
        & (Join-Path $PSScriptRoot "export_deck.ps1") docs\checkin\final\GridWatch_Final.pptx data\deck\final_png
    }
    $demos = Join-Path $root "data\deck\demos"
    foreach ($clip in "pipeline_demo.mp4", "app_demo.mp4") {
        if (-not (Test-Path (Join-Path $demos $clip))) {
            Write-Warning "data\deck\demos\$clip is missing: its slide shows the shot list. Record it, then re-run with -SkipEvidence."
        }
    }
    Write-Output "Frozen: docs\checkin\final\GridWatch_Final.pptx and .pdf. Commit docs\evidence\, then send"
    Write-Output "this exact .pptx to everyone and do not rebuild it once the team starts recording."
} finally {
    Pop-Location
}
