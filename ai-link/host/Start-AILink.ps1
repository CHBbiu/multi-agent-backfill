$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
$database = Join-Path $PSScriptRoot 'local\relay.db'
$config = Join-Path $PSScriptRoot 'local\executor.json'
$logs = Join-Path $PSScriptRoot 'logs'
$relayArgument = '"{0}"' -f $database
$executorArgument = '"{0}"' -f $config

$processes = Get-CimInstance Win32_Process -Filter "Name='python.exe'"
$relayRunning = @($processes | Where-Object {
    $_.CommandLine -like '*-m apb.relay*' -and $_.CommandLine.Contains($database)
}).Count -gt 0
$executorRunning = @($processes | Where-Object {
    $_.CommandLine -like '*-m apb.executor*' -and $_.CommandLine.Contains($config)
}).Count -gt 0

if (-not $relayRunning) {
    if (Get-NetTCPConnection -LocalPort 8787 -State Listen -ErrorAction SilentlyContinue) {
        throw 'Port 8787 is already occupied.'
    }
    Start-Process -FilePath $python -ArgumentList @('-m', 'apb.relay', '--db', $relayArgument, 'serve', '--host', '127.0.0.1', '--port', '8787') -WindowStyle Hidden -RedirectStandardOutput "$logs\relay.out.log" -RedirectStandardError "$logs\relay.err.log"
}

for ($attempt = 0; $attempt -lt 20; $attempt++) {
    curl.exe --silent --fail --max-time 1 http://127.0.0.1:8787/v1/health | Out-Null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep -Milliseconds 250
}
if ($LASTEXITCODE -ne 0) { throw "AI Link relay did not start. See $logs\relay.err.log" }

if (-not $executorRunning) {
    $settings = Get-Content -LiteralPath $config -Raw | ConvertFrom-Json
    if (-not (Test-Path -LiteralPath $settings.backend_options.binary)) {
        $codex = Get-Command codex -CommandType Application -ErrorAction SilentlyContinue
        if ($codex) {
            $settings.backend_options.binary = $codex.Source
        } else {
            $package = Get-AppxPackage -Name OpenAI.Codex | Select-Object -First 1
            if (-not $package) { throw 'Could not locate Codex CLI.' }
            $settings.backend_options.binary = Join-Path $package.InstallLocation 'app\resources\codex.exe'
        }
        [IO.File]::WriteAllText($config, ($settings | ConvertTo-Json -Depth 8))
    }
    # The standalone CLI uses its own Windows sandbox, not the packaged desktop runtime.
    $desktopVariables = @('CODEX_APP_TOOLS_PIPE_PATH', 'CODEX_APP_RUNTIME_CLI_PATH', 'CODEX_WINDOWS_REGISTERED_CORE', 'CODEX_WINDOWS_SANDBOX_PACKAGE_FAMILY')
    $previousValues = @{}
    foreach ($name in $desktopVariables) {
        $previousValues[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, $null, 'Process')
    }
    try {
        Start-Process -FilePath $python -ArgumentList @('-m', 'apb.executor', '--config', $executorArgument) -WindowStyle Hidden -RedirectStandardOutput "$logs\executor.out.log" -RedirectStandardError "$logs\executor.err.log"
    } finally {
        foreach ($name in $desktopVariables) {
            [Environment]::SetEnvironmentVariable($name, $previousValues[$name], 'Process')
        }
    }
}
Write-Output 'AI Link relay is running. The executor is starting or already running.'
