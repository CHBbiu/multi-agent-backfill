$ErrorActionPreference = 'Stop'
$address = '10.0.10.126'
$port = 8443
$directory = Join-Path $PSScriptRoot 'https'
$caddy = Join-Path $directory 'caddy.exe'
$configuration = Join-Path $directory 'Caddyfile'

if (-not (Get-NetIPAddress -IPAddress $address -AddressFamily IPv4 -ErrorAction SilentlyContinue)) {
    throw "The office address $address is unavailable. Check the network connection and relay address."
}
& (Join-Path $PSScriptRoot 'Start-AILink.ps1')

$listener = Get-NetTCPConnection -LocalAddress $address -LocalPort $port -State Listen -ErrorAction SilentlyContinue
if ($listener) {
    $owner = Get-Process -Id $listener.OwningProcess
    if ($owner.Path -ne $caddy) { throw "Another program is using ${address}:$port." }
} else {
    $configArgument = '"{0}"' -f $configuration
    Start-Process -FilePath $caddy -ArgumentList @('run', '--config', $configArgument, '--adapter', 'caddyfile') -WorkingDirectory $directory -WindowStyle Hidden -RedirectStandardOutput (Join-Path $directory 'caddy.out.log') -RedirectStandardError (Join-Path $directory 'caddy.err.log')
}
Write-Output "AI Link HTTPS endpoint: https://${address}:$port"
