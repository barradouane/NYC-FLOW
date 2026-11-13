param([switch]$KeepHadoop)
. "$PSScriptRoot\activate.ps1"
$statePath = Join-Path $projectRoot '.runtime\project-processes.json'
if (Test-Path -LiteralPath $statePath) {
    $state = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json
    foreach ($entry in $state) {
        $process = Get-Process -Id $entry.id -ErrorAction SilentlyContinue
        if ($process -and $process.StartTime.ToUniversalTime().ToString('o') -eq $entry.started) {
            & taskkill.exe /PID $entry.id /T /F
            if ($LASTEXITCODE -ne 0 -and (Get-Process -Id $entry.id -ErrorAction SilentlyContinue)) { throw "Could not stop $($entry.name)" }
        }
    }
    Remove-Item -LiteralPath $statePath
}
$canonicalRoot = [System.IO.Path]::GetFullPath($projectRoot).TrimEnd('\')
$projectPattern = [regex]::Escape($canonicalRoot) + '(?:[\\/]|["\s]|$)'
$serviceNames = 'api|analytics|historical|insights|mobility|replay|streaming'
$servicePattern = '(?:-m\s+(?:uvicorn\s+)?services\.(?:' + $serviceNames + ')\.(?:main|prepare|ingest)(?::app)?\b|[\\/]services[\\/](?:' + $serviceNames + ')[\\/](?:main|prepare|ingest)\.py(?:["\s]|$))'
$orphans = Get-CimInstance Win32_Process -Filter "Name = 'python.exe' OR Name = 'java.exe'" -ErrorAction SilentlyContinue | Where-Object {
    $_.CommandLine -and $_.CommandLine -match $projectPattern -and $_.CommandLine -match $servicePattern
}
foreach ($candidate in $orphans) {
    $running = Get-Process -Id $candidate.ProcessId -ErrorAction SilentlyContinue
    if ($running -and [math]::Abs(($running.StartTime.ToUniversalTime() - $candidate.CreationDate.ToUniversalTime()).TotalMilliseconds) -lt 1) {
        & taskkill.exe /PID $candidate.ProcessId /T /F
        if ($LASTEXITCODE -ne 0 -and (Get-Process -Id $candidate.ProcessId -ErrorAction SilentlyContinue)) {
            throw "Could not stop project process $($candidate.ProcessId)"
        }
    }
}
Push-Location $projectRoot
try { & docker compose stop; if ($LASTEXITCODE -ne 0) { throw 'Container stop failed' } }
finally { Pop-Location }
if (!$KeepHadoop) { & "$PSScriptRoot\stop-hadoop.ps1" }
Write-Output 'Project stopped. Redis, Kafka and HDFS data retained.'
