$n='RPA-Repair-Memory-Sync';
$dir="$HOME\.rpa-memory";
$pw=Join-Path (Split-Path ((Get-Content "$dir\memory.cmd" -Encoding ascii)[1].Split('"')[1])) 'pythonw.exe';
$arg='-X utf8 "'+$dir+'\repair_node.py" sync';
if(!(Test-Path $pw)){throw 'pythonw'};
$ex=Get-ScheduledTask -TaskName $n -ErrorAction Ignore;
if(!$ex){$ac=New-ScheduledTaskAction -Execute $pw -Argument $arg -WorkingDirectory $dir;
$tr=New-ScheduledTaskTrigger -Once -At ((Get-Date).AddMinutes(3)) -RepetitionInterval (New-TimeSpan -Hours 1);
$st=New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit (New-TimeSpan -Minutes 5) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew;
Register-ScheduledTask -TaskName $n -User ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -Action $ac -Trigger $tr -Settings $st|Out-Null};
if((Get-ScheduledTask -TaskName $n).Actions.Arguments -eq $arg){Start-ScheduledTask -TaskName $n;
Write-Output 'SYNC_OK'}
