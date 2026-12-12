# Build the course submission zip: the committed repository (HEAD) plus the local-only
# presentation files. No data, no secrets: git archive packs tracked files only, and a guard
# refuses data folders, keys, Parquet and hour-level NYISO extracts.
#   powershell -NoProfile -ExecutionPolicy Bypass -File tools\package_submission.ps1
# Output: data\submission\GridWatch_Team5_<yyyymmdd>.zip (data\ is gitignored).
# Before: commit everything, re-export the evidence, rebuild the deck
# (python tools/build_final_deck.py) and export it to PDF (tools\export_deck.ps1).
# The recorded video is submitted on its own (MP4 or Zoom link), not inside the zip.
param([string]$Out)
$ErrorActionPreference = "Stop"
$root = (Resolve-Path "$PSScriptRoot\..").Path
Push-Location $root
try {
    if (git status --porcelain) {
        Write-Warning "Uncommitted changes are NOT in the zip: it packs HEAD. Commit first."
    }
    $sha = (git rev-parse --short HEAD).Trim()
    if (-not $Out) {
        $Out = Join-Path $root ("data\submission\GridWatch_Team5_{0}.zip" -f (Get-Date -Format yyyyMMdd))
    }
    New-Item -ItemType Directory -Force (Split-Path $Out) | Out-Null
    $staging = Join-Path ([System.IO.Path]::GetTempPath()) "gridwatch_submission_$sha"
    if (Test-Path $staging) { Remove-Item -Recurse -Force $staging }
    New-Item -ItemType Directory -Force $staging | Out-Null

    # 1. The repository at HEAD (tracked files only)
    $repoZip = Join-Path $staging "repo.zip"
    git archive --format=zip --prefix=gridwatch/ -o $repoZip HEAD
    if ($LASTEXITCODE -ne 0) { throw "git archive failed" }
    Expand-Archive $repoZip -DestinationPath $staging
    Remove-Item $repoZip

    # 2. Presentation files, which stay out of git (team rule)
    $pres = Join-Path $staging "presentation"
    New-Item -ItemType Directory $pres | Out-Null
    $final = Join-Path $root "docs\checkin\final"
    foreach ($name in "GridWatch_Final.pdf", "GridWatch_Final.pptx", "GridWatch_Final_scripts.md") {
        $f = Join-Path $final $name
        if (Test-Path $f) { Copy-Item $f $pres } else { Write-Warning "missing $f (not packed)" }
    }

    # 3. Guard: nothing that is data or a secret
    $deny = '\\data\\|\\\.venv\\|(^|\\)\.env$|config\.local\.ps1$|\.(p8|pem|key|parquet|jsonl\.gz|csv\.gz)$|crosscheck_.*\.csv$'
    $bad = @(Get-ChildItem -Recurse -File $staging | Where-Object {
        $_.FullName.Substring($staging.Length) -match $deny
    })
    if ($bad.Count) { throw "refusing to pack: $($bad.FullName -join ', ')" }

    if (Test-Path $Out) { Remove-Item -Force $Out }
    # Windows PowerShell 5.1 Compress-Archive writes backslash entry names, which macOS
    # Archive Utility extracts as flat files; bsdtar (tar.exe, Windows 10+) writes "/".
    $Out = $ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Out)
    Push-Location $staging
    try {
        & "$env:SystemRoot\System32\tar.exe" -a -c -f $Out gridwatch presentation
        if ($LASTEXITCODE -ne 0) { throw "tar failed" }
    } finally {
        Pop-Location
    }
    $n =(Get-ChildItem -Recurse -File $staging).Count
    $mb = [math]::Round((Get-Item $Out).Length / 1MB, 1)
    Remove-Item -Recurse -Force $staging
    Write-Output "Packed $n files from HEAD $sha + presentation: $Out ($mb MB)"
} finally {
    Pop-Location
}
