# Only read the local queue when idle. No credentials are stored.
[CmdletBinding()]
param([switch]$Probe)
$ErrorActionPreference = 'Stop'
$base = Split-Path $PSScriptRoot -Parent
$name = 'RPA-J-UU-Fallback'
if ($Probe) { $name += '-Probe' }
$venv = Join-Path $base '.venv\Scripts\python.exe'
$python = (& $venv -c "import sys,pathlib;print(pathlib.Path(sys._base_executable).with_name('pythonw.exe'))").Trim()
if (!(Test-Path -LiteralPath $python)) { throw 'Python installation unavailable' }
$entry = Join-Path $PSScriptRoot 'j_uu_task.py'
$parameters = '-B -X utf8 "'+$entry+'"'
if ($Probe) { $parameters += ' --test' }
$existing = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if ($existing -and ($existing.State -eq 'Running' -or $existing.Actions.Arguments -ne $parameters)) {
    throw 'Task is running or refers to a different program'
}
$action = New-ScheduledTaskAction -Execute $python -Argument $parameters -WorkingDirectory $base
$principal = New-ScheduledTaskPrincipal -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 95) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$options = @{}
if (!$Probe) {
    $options.Trigger = New-ScheduledTaskTrigger -Once -At (Get-Date).AddSeconds(20) -RepetitionInterval (New-TimeSpan -Minutes 1)
}
Register-ScheduledTask -TaskName $name -Action $action -Principal $principal -Settings $settings @options -Force | Select-Object TaskName,State
if ($Probe) {
    $before = (Get-ScheduledTaskInfo -TaskName $name).LastRunTime
    Start-ScheduledTask -TaskName $name
    $deadline = (Get-Date).AddMinutes(3)
    do {
        Start-Sleep -Seconds 2
        $info = Get-ScheduledTaskInfo -TaskName $name
        $state = (Get-ScheduledTask -TaskName $name).State
    } while (($info.LastRunTime -le $before -or $state -eq 'Running') -and (Get-Date) -lt $deadline)
    if ($info.LastRunTime -le $before -or $info.LastTaskResult -ne 0 -or $state -eq 'Running') {throw "UU probe failed $($info.LastTaskResult)"}
    Unregister-ScheduledTask -TaskName $name -Confirm:$false
    Write-Output 'Read-only UU round trip verified'
}
