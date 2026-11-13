. "$PSScriptRoot\activate.ps1"
$statePath = Join-Path $projectRoot '.runtime\project-processes.json'
$state = @()
if (Test-Path -LiteralPath $statePath) { $state = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json }
$previous = $state | Where-Object { $_.name -eq 'insights' }
if ($previous) {
    $running = Get-Process -Id $previous.id -ErrorAction SilentlyContinue
    if ($running -and $running.StartTime.ToUniversalTime().ToString('o') -eq $previous.started) {
        Write-Output 'Insights enrichment already running.'
        return
    }
}
$entry = Join-Path $PSScriptRoot 'run-insights.ps1'
$process = Start-Process -FilePath 'powershell.exe' -ArgumentList "-NoProfile -ExecutionPolicy Bypass -File `"$entry`" -All" -WindowStyle Hidden -WorkingDirectory $projectRoot -RedirectStandardOutput (Join-Path $env:HADOOP_LOG_DIR 'insights.stdout.log') -RedirectStandardError (Join-Path $env:HADOOP_LOG_DIR 'insights.stderr.log') -PassThru
$state = @($state | Where-Object { $_.name -ne 'insights' }) + @([ordered]@{name='insights';id=$process.Id;started=$process.StartTime.ToUniversalTime().ToString('o')})
ConvertTo-Json -InputObject @($state) | Set-Content -LiteralPath $statePath -Encoding UTF8
Write-Output 'Insights enrichment started. Completed months remain available.'
