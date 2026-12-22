$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$python = Join-Path $root '.venv\Scripts\pythonw.exe'
$financePython = Join-Path ([Environment]::GetFolderPath('Desktop')) '财分中枢系统\finance-center-platform\backend\.venv\Scripts\pythonw.exe'
$identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
$jobs = @(
    @{Name='RPA-Unknown-Health'; Script='monitor_health.py'; Minutes=1; Exe=$python},
    @{Name='RPA-Unknown-Report-Audit'; Script='report_audit.py'; Minutes=5; Offset=1; Exe=$python},
    @{Name='RPA-Unknown-Receipt-Audit'; Script='receipt_audit.py'; Minutes=5; Offset=3; Exe=$financePython}
)
function Get-NextAuditStart([datetime]$Now, [int]$Offset) {
    $at = $Now.Date.AddHours($Now.Hour).AddMinutes($Now.Minute - ($Now.Minute % 5) + $Offset)
    if ($at -le $Now.AddSeconds(5)) { $at = $at.AddMinutes(5) }
    return $at
}
foreach ($job in $jobs) {
    $file = Join-Path $PSScriptRoot $job.Script
    if (!(Test-Path -LiteralPath $job.Exe) -or !(Test-Path -LiteralPath $file)) { throw "Missing dependency for $file" }
    $existing = Get-ScheduledTask -TaskName $job.Name -ErrorAction SilentlyContinue
    if ($existing -and ($existing.Actions.Arguments -ne ('"' + $file + '"') -or $existing.State -eq 'Disabled')) {
        throw "Existing unrelated or disabled task $($job.Name)"
    }
}
foreach ($job in $jobs) {
    $file = Join-Path $PSScriptRoot $job.Script
    $action = New-ScheduledTaskAction -Execute $job.Exe -Argument ('"' + $file + '"') -WorkingDirectory $root
    $at = (Get-Date).AddMinutes($job.Minutes)
    if ($job.ContainsKey('Offset')) {
        $at = Get-NextAuditStart -Now (Get-Date) -Offset $job.Offset
    }
    $trigger = New-ScheduledTaskTrigger -Once -At $at -RepetitionInterval (New-TimeSpan -Minutes $job.Minutes)
    $settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit (New-TimeSpan -Minutes $job.Minutes) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable
    # Missed audits are covered by the next scan. Do not run both at logon.
    if ($job.ContainsKey('Offset')) { $settings.StartWhenAvailable = $false }
    Register-ScheduledTask -Force -TaskName $job.Name -User $identity -Trigger $trigger -Action $action -Settings $settings | Out-Null
    if (!$job.ContainsKey('Offset')) { Start-ScheduledTask -TaskName $job.Name }
}

