# Register a one-time Windows task that pauses the stream schedulers at a given local time.
#   powershell -ExecutionPolicy Bypass -File tools\gcp\schedule_pause.ps1 -At "2026-11-18 23:30"
# Remove it: Unregister-ScheduledTask -TaskName "GridWatch pause streams" -Confirm:$false
param([string]$At = "2026-11-18 23:30")
$ErrorActionPreference = "Stop"
$script = Join-Path $PSScriptRoot "pause_and_log.ps1"
$action = New-ScheduledTaskAction -Execute "powershell.exe" `
    -Argument "-NoProfile -ExecutionPolicy Bypass -File `"$script`""
$trigger = New-ScheduledTaskTrigger -Once -At ([datetime]::Parse($At))
# StartWhenAvailable: if the laptop is asleep at that time, run as soon as it wakes.
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 10)
Register-ScheduledTask -TaskName "GridWatch pause streams" -Action $action -Trigger $trigger `
    -Settings $settings -Description "Pause GridWatch Cloud Scheduler jobs after the Week 8 check-in" -Force |
    Out-Null
$task = Get-ScheduledTask -TaskName "GridWatch pause streams"
$info = $task | Get-ScheduledTaskInfo
Write-Output "Registered '$($task.TaskName)': state=$($task.State), next run=$($info.NextRunTime)"
