$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$name = 'RPA-Backfill-Hourly-Failures'
$python = Join-Path $root '.venv\Scripts\pythonw.exe'
$script = Join-Path $PSScriptRoot 'unknown_dispatch.py'
$arguments = '"' + $script + '" --hourly-failures'
foreach ($file in @($python,$script,(Join-Path $PSScriptRoot 'hourly_failures.py'),
        (Join-Path $PSScriptRoot 'hourly_bot.py'),(Join-Path $root 'config\local\hourly-failures.dpapi'),
        (Join-Path $PSScriptRoot 'runtime\unknown-watch\state.sqlite3'),
        (Join-Path $root 'config\local\unknown-watch.json'))) {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Missing dependency $file" }
}
$old = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($old -and ($old.Actions.Arguments -ne $arguments -or $old.State -ne 'Ready')) {
    throw "Check existing task $name before updating"
}
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -Argument $arguments -WorkingDirectory $root
$now = Get-Date
$at = $now.Date.AddHours($now.Hour).AddMinutes(1)
if ($at -le $now) { $at = $at.AddHours(1) }
$trigger = New-ScheduledTaskTrigger -Once -At $at -RepetitionInterval (New-TimeSpan -Hours 1)
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 30) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 2) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $name -User $identity -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Get-ScheduledTaskInfo -TaskName $name | Select-Object TaskName,NextRunTime
