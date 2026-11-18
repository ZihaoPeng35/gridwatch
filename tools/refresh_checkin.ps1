# One command before uploading the check-in deck: pull the latest live-stream evidence
# from GCP, summarize it, rebuild the deck and export PDF + PNGs.
#   powershell -ExecutionPolicy Bypass -File tools\refresh_checkin.ps1
$ErrorActionPreference = "Stop"
$root = Resolve-Path "$PSScriptRoot\.."
$py = Join-Path $root ".venv\Scripts\python.exe"
& "$PSScriptRoot\gcp\export_evidence.ps1"
& $py (Join-Path $root "tools\summarize_stream_evidence.py")
if ($LASTEXITCODE -ne 0) { throw "summarize failed" }
& $py (Join-Path $root "tools\build_week8_deck.py")
if ($LASTEXITCODE -ne 0) { throw "deck build failed" }
& "$PSScriptRoot\export_deck.ps1" (Join-Path $root "docs\checkin\week8\GridWatch_Week8_Checkin.pptx") (Join-Path $root "data\deck\week8_png")
Write-Output "Deck refreshed: docs\checkin\week8\GridWatch_Week8_Checkin.pdf"
