param([string]$ExpectedHost, [string]$CodexExecutor)

$ErrorActionPreference = 'Stop'
$hostName = [Environment]::MachineName
if ($ExpectedHost -and $hostName -ne $ExpectedHost) {
    return @{error = 'host_mismatch'; host = $hostName} | ConvertTo-Json -Compress
}

function Read-ExecutorConfig([string]$Executor) {
    if (!$Executor) { return }
    $directory = Join-Path (Join-Path $env:USERPROFILE '.agent-peer-bridge') $Executor
    $file = Join-Path $directory 'executor.json'
    if (Test-Path -LiteralPath $file -PathType Leaf) {
        return Get-Content -LiteralPath $file -Raw -Encoding UTF8 | ConvertFrom-Json
    }
}

function Read-CodexQuota {
    $config = Read-ExecutorConfig $CodexExecutor
    $binary = $config.backend_options.binary
    if (!$binary -or !(Test-Path -LiteralPath $binary -PathType Leaf)) {
        $command = Get-Command codex.exe -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($command) {
            $binary = $command.Source
        } else {
            $package = Get-AppxPackage -Name OpenAI.Codex -ErrorAction SilentlyContinue | Select-Object -First 1
            if ($package) { $binary = Join-Path $package.InstallLocation 'app/resources/codex.exe' }
        }
    }
    if (!$binary -or !(Test-Path -LiteralPath $binary -PathType Leaf)) { return @{error = 'codex_missing'} }

    $start = [Diagnostics.ProcessStartInfo]::new($binary, 'app-server')
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardInput = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    $start.StandardOutputEncoding = [Text.Encoding]::UTF8
    $process = [Diagnostics.Process]::Start($start)
    try {
        $null = $process.StandardError.ReadToEndAsync()
        $deadline = [DateTime]::UtcNow.AddSeconds(20)
        function Request-Codex([string]$Json, [int]$RequestId) {
            $process.StandardInput.WriteLine($Json)
            $process.StandardInput.Flush()
            while ([DateTime]::UtcNow -lt $deadline) {
                $line = $process.StandardOutput.ReadLineAsync()
                $remaining = [Math]::Max(0, ($deadline - [DateTime]::UtcNow).TotalMilliseconds)
                if (!$line.Wait([int]$remaining) -or $null -eq $line.Result) { break }
                try { $message = ConvertFrom-Json -InputObject $line.Result } catch { continue }
                if ($message.id -eq $RequestId) { return $message }
            }
            throw 'Codex RPC unavailable'
        }

        $init = Request-Codex '{"method":"initialize","id":1,"params":{"clientInfo":{"name":"agent-quota-watch","version":"1"}}}' 1
        if ($init.error) { return @{error = 'codex_init_failed'} }
        $process.StandardInput.WriteLine('{"method":"initialized"}')
        $reply = Request-Codex '{"method":"account/rateLimits/read","id":2}' 2
        if ($reply.error) { return @{error = 'codex_limits_unavailable'; code = $reply.error.code} }

        $buckets = $reply.result.rateLimitsByLimitId
        if ($buckets -and $buckets.PSObject.Properties.Count) {
            $limits = @($buckets.PSObject.Properties | ForEach-Object { $_.Value })
        } else {
            $limits = @($reply.result.rateLimits)
        }
        $windows = foreach ($limit in $limits) {
            foreach ($kind in @('primary', 'secondary')) {
                $window = $limit.$kind
                if ($null -ne $window.usedPercent) {
                    @{id = $limit.limitId; kind = $kind; minutes = $window.windowDurationMins;
                      used = $window.usedPercent; reset = $window.resetsAt}
                }
            }
        }
        if (!$windows) { return @{error = 'codex_no_quota_windows'} }
        return @{windows = @($windows)}
    } finally {
        try { if (!$process.HasExited) { $process.Kill() } } catch [InvalidOperationException] {}
        $process.Dispose()
    }
}

$result = @{host = $hostName}
try { $result.codex = Read-CodexQuota } catch {
    $result.codex = @{error = 'codex_probe_failed'; detail = $_.Exception.GetType().Name}
}
$result | ConvertTo-Json -Compress -Depth 6
