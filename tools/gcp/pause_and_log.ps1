# Pause both stream schedulers and append the outcome to data\logs\pause.log.
# Used by the one-time Windows task from tools\gcp\schedule_pause.ps1; safe to run by hand.
# -DryRun walks the same path (auth, child process, logging) without pausing anything.
param([switch]$DryRun)
$root = Resolve-Path "$PSScriptRoot\..\.."
$logDir = Join-Path $root "data\logs"
New-Item -ItemType Directory -Force $logDir | Out-Null
$log = Join-Path $logDir "pause.log"
"=== $(Get-Date -Format s) pausing GridWatch schedulers (dry run: $DryRun)" | Out-File -Append -Encoding utf8 $log
try {
    # Separate process: gcloud writes progress to stderr, which must not abort this script.
    # `powershell -File` cannot bind "-Switch:$value"; pass the bare switch only when set.
    $extra = @()
    if ($DryRun) { $extra = @("-DryRun") }
    & powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$PSScriptRoot\99_teardown.ps1" @extra 2>&1 |
        ForEach-Object { "$_" } | Out-File -Append -Encoding utf8 $log
    if ($LASTEXITCODE -ne 0) { throw "99_teardown.ps1 exited with $LASTEXITCODE" }
    . "$PSScriptRoot\config.ps1"
    foreach ($s in @($Schedule, $EiaSchedule)) {
        $state = & gcloud scheduler jobs describe $s --location=$Region --project=$Project --format="value(state)"
        "$s state: $state" | Out-File -Append -Encoding utf8 $log
    }
    "OK" | Out-File -Append -Encoding utf8 $log
} catch {
    # Most likely cause: gcloud needs `gcloud auth login` again (UChicago reauth policy).
    "FAILED: $_" | Out-File -Append -Encoding utf8 $log
    exit 1
}
