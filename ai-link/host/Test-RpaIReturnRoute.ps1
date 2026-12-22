$ErrorActionPreference = 'Stop'
$source = Get-NetIPAddress -AddressFamily IPv4 -IPAddress '10.0.10.126'
$destination = '10.17.80.3/32'
$gateway = '10.0.8.1'
$existing = Get-NetRoute -DestinationPrefix $destination -ErrorAction SilentlyContinue
if ($existing) {
    if (-not ($existing | Where-Object { $_.InterfaceIndex -eq $source.InterfaceIndex -and $_.NextHop -eq $gateway })) {
        throw 'A different host route already exists.'
    }
    exit 0
}

$lifetime = New-TimeSpan -Hours 1
New-NetRoute -DestinationPrefix $destination -InterfaceIndex $source.InterfaceIndex `
    -NextHop $gateway -PolicyStore ActiveStore -RouteMetric 5 `
    -ValidLifetime $lifetime -PreferredLifetime $lifetime | Out-Null
