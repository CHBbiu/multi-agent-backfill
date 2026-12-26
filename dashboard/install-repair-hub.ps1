$ErrorActionPreference='Stop'
$root=Split-Path $PSScriptRoot
$task='RPA-Repair-Memory-Hub'
$py=Join-Path $root '.venv\Scripts\pythonw.exe'
$file=Join-Path $PSScriptRoot 'repair_hub.py'
$current=Get-ScheduledTask -TaskName $task -ErrorAction SilentlyContinue
if($env:COMPUTERNAME -ne 'LAPTOP-P1K1LSA6' -or !(Test-Path $py) -or !(Test-Path $file)){throw 'Unknown hub'}
if($current -and ($current.Actions.Arguments -ne ('-X utf8 "'+$file+'"') -or $current.Actions.Execute -ne $py)){throw 'Task name taken'}
$cfg=tailscale serve status --json|ConvertFrom-Json
if($cfg.TCP.'9444' -and ($cfg.TCP.'9444'.TCPForward -ne '127.0.0.1:18944' -or $cfg.TCP.'9444'.ProxyProtocol -ne 1 -or !$cfg.TCP.'9444'.TerminateTLS)){throw 'Serve port taken'}
if(!$current){
 $user=[Security.Principal.WindowsIdentity]::GetCurrent().Name
 $action=New-ScheduledTaskAction -Execute $py -Argument ('-X utf8 "'+$file+'"') -WorkingDirectory $root
 $settings=New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 5 -RestartInterval (New-TimeSpan -Minutes 1) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
 Register-ScheduledTask -TaskName $task -User $user -Action $action -Trigger (New-ScheduledTaskTrigger -AtLogOn -User $user) -Settings $settings|Out-Null
}
if($current.State -ne 'Running'){Start-ScheduledTask -TaskName $task;Start-Sleep -Seconds 3}
if((Get-ScheduledTask -TaskName $task).State -ne 'Running'){throw 'Hub not running'}
$r=Invoke-RestMethod http://127.0.0.1:18945/v1/catalog
if($r.source -ne 'api' -or !$r.cases.Count){throw 'Missing index'}
if(!$cfg.TCP.'9444'){
 tailscale serve --bg --yes --proxy-protocol=1 --tls-terminated-tcp=9444 tcp://127.0.0.1:18944
 if($LASTEXITCODE){throw 'Serve failed'}
}
tailscale serve status
