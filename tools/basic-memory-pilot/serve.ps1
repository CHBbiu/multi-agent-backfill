$ErrorActionPreference = 'Stop'
$root = (Resolve-Path (Join-Path $PSScriptRoot '../..')).Path
$runtime = Join-Path $root 'config/local/basic-memory'
$bm = Join-Path $runtime '.venv-uv/Scripts/basic-memory.exe'
if (!(Test-Path -LiteralPath $bm -PathType Leaf)) { throw 'Basic Memory v1.1.0 is missing from the pilot environment.' }

$env:BASIC_MEMORY_HOME = Join-Path $runtime 'home'
$env:BASIC_MEMORY_CONFIG_DIR = Join-Path $runtime 'state'
$env:BASIC_MEMORY_PROJECT_ROOT = Join-Path $runtime 'projects'
$env:PYTHONUTF8 = '1'
$pilot = Join-Path $env:BASIC_MEMORY_PROJECT_ROOT 'rpa-solutions-pilot'
$production = Join-Path $env:BASIC_MEMORY_PROJECT_ROOT 'rpa-solutions'
New-Item -ItemType Directory -Path $env:BASIC_MEMORY_HOME, $env:BASIC_MEMORY_CONFIG_DIR, $pilot, $production -Force | Out-Null
$config = Join-Path $env:BASIC_MEMORY_CONFIG_DIR 'config.json'
if (!(Test-Path -LiteralPath $config)) {
    $settings = @{
        default_project = 'rpa-solutions'
        projects = @{
            'rpa-solutions-pilot' = @{ path = $pilot; mode = 'local' }
            'rpa-solutions' = @{ path = $production; mode = 'local' }
        }
    }
    [IO.File]::WriteAllText($config, ($settings | ConvertTo-Json -Depth 5))
}
$serviceOptions = @{
    FilePath = $bm
    ArgumentList = 'mcp --transport streamable-http --host 127.0.0.1 --port 8781'
    WorkingDirectory = $runtime
    WindowStyle = 'Hidden'
    RedirectStandardOutput = Join-Path $runtime 'service.out.log'
    RedirectStandardError = Join-Path $runtime 'service.err.log'
}
$service = Start-Process @serviceOptions -Wait -PassThru
exit $service.ExitCode
