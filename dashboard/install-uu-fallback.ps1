# Interactive user is required by the signed-in UU desktop client.
$ErrorActionPreference='Stop'
$root=Split-Path $PSScriptRoot -Parent
$venv=Join-Path $root '.venv\Scripts\python.exe'
$python=(& $venv -c "import sys,pathlib;print(pathlib.Path(sys._base_executable).with_name('pythonw.exe'))").Trim()
$entry=Join-Path $PSScriptRoot 'uu_fallback.py'
if (!(Test-Path -LiteralPath $python) -or !(Test-Path -LiteralPath $entry)) {throw 'Missing Python or worker'}
$name='RPA-UU-Original-Check'
$param='-B -X utf8 "'+$entry+'"'
$existing=Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
if($existing -and ($existing.State -eq 'Running' -or $existing.Actions.Count -ne 1 -or $existing.Actions.Execute -ne $python -or $existing.Actions.Arguments -ne $param)){throw 'Check current task before switching'}
$principal=New-ScheduledTaskPrincipal -UserId ([System.Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
$action=New-ScheduledTaskAction -Execute $python -Argument $param -WorkingDirectory $root
$settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes 7) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
$trigger=New-ScheduledTaskTrigger -Once -At (Get-Date).AddSeconds(10) -RepetitionInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName $name -Action $action -Trigger $trigger -Settings $settings -Principal $principal -Force | Select-Object TaskName,State
