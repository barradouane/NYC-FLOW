. "$PSScriptRoot\activate.ps1"
$statePath = Join-Path $projectRoot '.runtime\project-processes.json'
$state = @()
if (Test-Path -LiteralPath $statePath) { $state = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json }
$previous = $state | Where-Object { $_.name -eq 'historical' }
if ($previous) {
    $running = Get-Process -Id $previous.id -ErrorAction SilentlyContinue
    if ($running -and $running.StartTime.ToUniversalTime().ToString('o') -eq $previous.started) {
        Write-Output 'Historical import already running.'
        return
    }
}
$entry = Join-Path $PSScriptRoot 'run-history.ps1'
$process = Start-Process -FilePath 'powershell.exe' -ArgumentList "-NoProfile -ExecutionPolicy Bypass -File `"$entry`" -All" -WindowStyle Hidden -WorkingDirectory $projectRoot -RedirectStandardOutput (Join-Path $env:HADOOP_LOG_DIR 'historical.stdout.log') -RedirectStandardError (Join-Path $env:HADOOP_LOG_DIR 'historical.stderr.log') -PassThru
$state = @($state | Where-Object { $_.name -ne 'historical' }) + @([ordered]@{name='historical';id=$process.Id;started=$process.StartTime.ToUniversalTime().ToString('o')})
ConvertTo-Json -InputObject @($state) | Set-Content -LiteralPath $statePath -Encoding UTF8
Write-Output 'Historical import started. Progress is visible in the dashboard.'
