param(
    [string] $DatabaseEnv = (Join-Path $PSScriptRoot '..\config\local\task-db.env'),
    [string] $Python = (Join-Path $PSScriptRoot '..\.venv\Scripts\python.exe'),
    [int] $Port = 8765,
    [switch] $InitQueue
)

$ErrorActionPreference = 'Stop'
$Arguments = @((Join-Path $PSScriptRoot 'dashboard.py'), '--port', $Port)
if (Test-Path -LiteralPath $DatabaseEnv) { $Arguments += @('--db-env', $DatabaseEnv) }
if ($InitQueue) { $Arguments += '--init-queue' }
& $Python @Arguments
exit $LASTEXITCODE
