$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path $PSScriptRoot -Parent
Push-Location $projectRoot
try {
    if (!(Test-Path -LiteralPath '.venv\Scripts\python.exe')) {
        & python -m venv .venv
        if ($LASTEXITCODE -ne 0) { throw 'Python environment creation failed' }
    }
    & .\.venv\Scripts\python.exe -m pip install -e .
    if ($LASTEXITCODE -ne 0) { throw 'Python dependency installation failed' }
    if (!(Test-Path -LiteralPath '.env')) { Copy-Item -LiteralPath 'config\environment.example' -Destination '.env' }
    & npm.cmd --prefix dashboard ci
    if ($LASTEXITCODE -ne 0) { throw 'Dashboard dependency installation failed' }
    & npm.cmd --prefix dashboard run build
    if ($LASTEXITCODE -ne 0) { throw 'Dashboard build failed' }
    & .\.venv\Scripts\python.exe -m services.reference.main
    if ($LASTEXITCODE -ne 0) { throw 'Reference download failed' }
} finally { Pop-Location }
