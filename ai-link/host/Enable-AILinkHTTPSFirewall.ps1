$ErrorActionPreference = 'Stop'
$ruleName = 'Gary-AI-Link-HTTPS-RPA-I-In'
$oldRuleName = 'Gary-AI-Link-HTTPS-WLAN-In'
$address = '10.0.10.126'
$remoteAddress = '10.17.80.3'
$program = Join-Path $PSScriptRoot 'https\caddy.exe'
if (-not (Test-Path -LiteralPath $program -PathType Leaf)) { throw 'Caddy is not installed.' }
$interface = Get-NetIPAddress -IPAddress $address -AddressFamily IPv4

if (-not (Get-NetFirewallRule -Name $ruleName -ErrorAction SilentlyContinue)) {
    New-NetFirewallRule -Name $ruleName -DisplayName 'AI Link HTTPS (RPA computer I)' `
        -Direction Inbound -Action Allow -Protocol TCP -LocalPort 8443 `
        -LocalAddress $address -RemoteAddress $remoteAddress `
        -InterfaceAlias $interface.InterfaceAlias -Profile Any -Program $program | Out-Null
}
if (Get-NetFirewallRule -Name $oldRuleName -ErrorAction SilentlyContinue) {
    Disable-NetFirewallRule -Name $oldRuleName | Out-Null
}
