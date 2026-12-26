# Register only the local daily review; never change collection or alert schedules.
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$python = Join-Path $root '.venv\Scripts\pythonw.exe'
$script = Join-Path $PSScriptRoot 'repair_review.py'
if (!(Test-Path -LiteralPath $python) -or !(Test-Path -LiteralPath $script)) { throw 'Missing review runtime' }
if ((Get-TimeZone).Id -ne 'China Standard Time') { throw 'Schedule must use Beijing local time' }
$task = 'RPA-Repair-Memory-Daily-Review'
$current = Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue
if ($current -and ($current.State -eq 'Running' -or $current.Actions.Arguments -notlike '*repair_review.py*')) {
    throw 'Review already running or name belongs to a different task'
}
$user = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -Argument ('-X utf8 "' + $script + '"') -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -Daily -At '23:30'
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Hours 1) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 15) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
Register-ScheduledTask -TaskName $task -User $user -Action $action -Trigger $trigger -Settings $settings -Force | Out-Null
Get-ScheduledTaskInfo -TaskName $task | Select-Object TaskName,NextRunTime
