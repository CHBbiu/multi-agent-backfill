param([long]$PilotLedger, [switch]$Indexed, [switch]$NoAlerts)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$python = Join-Path $root '.venv/Scripts/pythonw.exe'
$script = Join-Path $PSScriptRoot 'unknown_dispatch.py'
$commandLine = '"' + $script + '"'
if ($PilotLedger -gt 0) { $commandLine += ' --pilot ' + $PilotLedger }
if ($Indexed) { $commandLine += ' --indexed' }
if ($NoAlerts) { $commandLine += ' --no-alerts' }
$config = Join-Path $root 'config/local/unknown-watch.json'
if (!(Test-Path -LiteralPath $config -PathType Leaf)) { throw 'Missing local dispatcher configuration' }
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $python -Argument $commandLine -WorkingDirectory $root
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $identity
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 10 -RestartInterval (New-TimeSpan -Minutes 1) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$name = 'RPA-Unknown-Backfill-Dispatcher'
$current = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($current -and $current.State -eq 'Running') {
    throw 'Dispatcher already running. Drain active work before changing the rollout scope.'
}
if ($Indexed -and $PilotLedger -le 0) {
    $monitorName = 'RPA-Unknown-Indexed-Monitor'
    $monitor = Get-ScheduledTask -TaskName $monitorName -ErrorAction SilentlyContinue
    if (!$monitor -or $monitor.State -ne 'Running') {
        $monitorScript = Join-Path $PSScriptRoot 'unknown_watch.py'
        $monitorAction = New-ScheduledTaskAction -Execute $python -Argument ('"' + $monitorScript + '" --indexed') -WorkingDirectory $root
        # IgnoreNew keeps a healthy monitor running. A periodic trigger also
        # covers exits for which Windows does not perform RestartOnFailure.
        $retryTrigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddMinutes(1) -RepetitionInterval (New-TimeSpan -Minutes 1)
        Register-ScheduledTask -Force -TaskName $monitorName -User $identity -Trigger @($trigger,$retryTrigger) -Action $monitorAction -Settings $settings | Out-Null
        Start-ScheduledTask -TaskName $monitorName
    }
}
Register-ScheduledTask -Force -TaskName $name -User $identity -Trigger $trigger -Action $action -Settings $settings | Out-Null
Start-ScheduledTask -TaskName $name
Get-ScheduledTask -TaskName $name | Select-Object TaskName, State
