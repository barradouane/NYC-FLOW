param([switch]$SkipHistory)
. "$PSScriptRoot\activate.ps1"
Push-Location $projectRoot
try {
    if (!(Test-Path -LiteralPath dashboard\dist\index.html)) { throw 'Run scripts/setup-project.ps1 first.' }
    & docker volume create nyc-traffic-cache | Out-Null
    & docker compose up -d --wait --remove-orphans
    if ($LASTEXITCODE -ne 0) { throw 'Start Docker Desktop, then retry.' }
    try { Invoke-RestMethod 'http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' -TimeoutSec 3 | Out-Null }
    catch { & "$PSScriptRoot\start-hadoop.ps1" }
    if (!(Test-Path -LiteralPath '.runtime\warehouse\raw-manifest.json')) {
        & $venvPython -m services.historical.ingest
        if ($LASTEXITCODE -ne 0) { throw 'HDFS source ingestion failed' }
    }
    & $venvPython -m services.control.main
    if ($LASTEXITCODE -ne 0) { throw 'Project initialization failed' }
    $statePath = Join-Path $projectRoot '.runtime\project-processes.json'
    $state = @()
    if (Test-Path -LiteralPath $statePath) { $state = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json }
    function Start-ProjectService($name, $executable, $arguments) {
        $owned = $state | Where-Object { $_.name -eq $name }
        if ($owned) {
            $running = Get-Process -Id $owned.id -ErrorAction SilentlyContinue
            if ($running -and $running.StartTime.ToUniversalTime().ToString('o') -eq $owned.started) { return }
        }
        $process = Start-Process -FilePath $executable -ArgumentList $arguments -WorkingDirectory $projectRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $env:HADOOP_LOG_DIR "$name.stdout.log") -RedirectStandardError (Join-Path $env:HADOOP_LOG_DIR "$name.stderr.log") -PassThru
        $script:state = @($state | Where-Object { $_.name -ne $name }) + @([ordered]@{name=$name;id=$process.Id;started=$process.StartTime.ToUniversalTime().ToString('o')})
        ConvertTo-Json -InputObject @($script:state) | Set-Content -LiteralPath $statePath -Encoding UTF8
    }
    Start-ProjectService 'api' $venvPython '-m uvicorn services.api.main:app --host 127.0.0.1 --port 8000'
    Start-ProjectService 'replay' $venvPython '-m services.replay.main'
    $analyticsEntry = Join-Path $PSScriptRoot 'run-analytics.ps1'
    Start-ProjectService 'analytics' 'powershell.exe' "-NoProfile -ExecutionPolicy Bypass -File `"$analyticsEntry`""
    $streamEntry = Join-Path $PSScriptRoot 'run-stream.ps1'
    Start-ProjectService 'streaming' 'powershell.exe' "-NoProfile -ExecutionPolicy Bypass -File `"$streamEntry`""
    if ((Get-ChildItem -LiteralPath '.runtime\warehouse\mobility\months' -Filter '*.json' -ErrorAction SilentlyContinue).Count -lt 117) {
        $mobilityEntry = Join-Path $PSScriptRoot 'run-mobility.ps1'
        Start-ProjectService 'mobility' 'powershell.exe' "-NoProfile -ExecutionPolicy Bypass -File `"$mobilityEntry`""
    }
    if (!$SkipHistory -and (Get-ChildItem -LiteralPath '.runtime\warehouse\months' -Filter '*.json' -ErrorAction SilentlyContinue).Count -lt 117) {
        $historyEntry = Join-Path $PSScriptRoot 'run-history.ps1'
        Start-ProjectService 'historical' 'powershell.exe' "-NoProfile -ExecutionPolicy Bypass -File `"$historyEntry`" -All"
    }
    if (!$SkipHistory -and (Get-ChildItem -LiteralPath '.runtime\warehouse\insights\months' -Filter '*.json' -ErrorAction SilentlyContinue).Count -lt 117) {
        $insightsEntry = Join-Path $PSScriptRoot 'run-insights.ps1'
        Start-ProjectService 'insights' 'powershell.exe' "-NoProfile -ExecutionPolicy Bypass -File `"$insightsEntry`" -All"
    }
    function Assert-ProjectServices {
        foreach ($entry in $state | Where-Object { $_.name -in @('api', 'replay', 'streaming', 'analytics') }) {
            $running = Get-Process -Id $entry.id -ErrorAction SilentlyContinue
            if (!$running -or $running.StartTime.ToUniversalTime().ToString('o') -ne $entry.started) {
                throw "Service $($entry.name) exited. Inspect .runtime/logs/$($entry.name).stderr.log"
            }
        }
    }
    $apiReady = $false
    $analyticsReady = $false
    $deadline = (Get-Date).AddSeconds(90)
    do {
        Assert-ProjectServices
        $apiReady = $false
        $analyticsReady = $false
        try {
            $health = Invoke-RestMethod 'http://127.0.0.1:8000/api/health' -TimeoutSec 2
            $apiReady = $health.status -eq 'ok'
        } catch { }
        try {
            $definition = Invoke-RestMethod 'http://127.0.0.1:8001/openapi.json' -TimeoutSec 2
            $analyticsReady = $definition.paths.PSObject.Properties.Name -contains '/mobility/history'
        } catch { }
        if ($apiReady -and $analyticsReady) { break }
        Start-Sleep -Seconds 1
    } until ((Get-Date) -ge $deadline)
    if (!$apiReady) { throw 'API not ready. Inspect .runtime/logs/api.stderr.log' }
    if (!$analyticsReady) { throw 'Analytics API not ready or missing /mobility/history. Inspect .runtime/logs/analytics.stderr.log' }
    for ($attempt = 0; $attempt -lt 3; $attempt++) {
        Start-Sleep -Seconds 1
        Assert-ProjectServices
    }
    Write-Output 'Dashboard: http://127.0.0.1:8000 | API: http://127.0.0.1:8000/docs'
    Write-Output 'HDFS: http://127.0.0.1:9870 | Spark streaming: http://127.0.0.1:4040'
} finally { Pop-Location }
