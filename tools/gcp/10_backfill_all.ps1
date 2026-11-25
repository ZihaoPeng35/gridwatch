# Start the whole history backfill at the agreed demo scope (asynchronous Cloud Run executions).
#   powershell -ExecutionPolicy Bypass -File tools\gcp\10_backfill_all.ps1 [-Build]
# Scope (2026-11-25, sized to finish by Dec 3 with a 2-day buffer):
#   EIA-930 bulk BALANCE      2015-07 .. now   (Q1 needs the full span)
#   NYISO pal/isolf/damlbmp_zone/realtime_zone  2015-07 .. now (small files)
#   NYISO realtime_gen        2024-01 .. now   (~230 M rows of the ~1 B-row history)
#   Open-Meteo weather        2023-07-01 .. now for all 120 points (~21 k weighted calls,
#                             i.e. about 3 daily executions under the 10 k/day free limit)
# Re-run the weather line once a day until its summary shows no skipped_budget units.
param([switch]$Build, [string]$Tag)
$ErrorActionPreference = "Stop"
. "$PSScriptRoot\config.ps1"
$root = Resolve-Path "$PSScriptRoot\..\.."
if (-not $Tag) { $Tag = (git -C $root rev-parse --short HEAD) }
$bf = Join-Path $PSScriptRoot "06_backfill.ps1"
$points = "gs://$Bucket/config/weather_point.csv"

$first = @{ Kind = "eia"; Start = "2015-07"; Tag = $Tag }
if ($Build) { $first.Build = $true }
& $bf @first
& $bf -Kind nyiso -Datasets "pal,isolf,damlbmp_zone,realtime_zone" -Start 2015-07 -Tasks 4 -Tag $Tag
& $bf -Kind nyiso -Datasets "realtime_gen" -Start 2024-01 -Tasks 4 -Tag $Tag
Invoke-Gcloud storage cp (Join-Path $root "models\reference\weather_point.csv") $points
& $bf -Kind weather -Points $points -Start 2023-07-01 -MaxCalls 9000 -Tag $Tag
Write-Output "Backfill started at demo scope with image tag $Tag."
