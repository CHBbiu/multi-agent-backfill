$ErrorActionPreference='Stop'
$pair = Join-Path $env:USERPROFILE '.agent-peer-bridge\win-b-pair'
$launcher=Join-Path $pair 'executor.pyw'
$cfg=Join-Path $pair 'executor.json'
$running=@(Get-CimInstance Win32_Process | Where-Object {
    $_.Name -in @('python.exe','pythonw.exe') -and
    ($_.CommandLine -like ('*'+$launcher+'*') -or $_.CommandLine -like ('*'+$cfg+'*'))
})
if (-not $running) {
    Start-Process -FilePath 'C:\Users\admin\AppData\Local\Gary-AI-Link\.venv\Scripts\pythonw.exe' -WindowStyle Hidden -WorkingDirectory (Join-Path $pair 'home') -ArgumentList ('-X utf8 "'+$launcher+'"')
}
