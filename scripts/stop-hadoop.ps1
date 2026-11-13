. "$PSScriptRoot\activate.ps1"
$statePath = Join-Path $projectRoot '.runtime\hadoop-processes.json'
if (!(Test-Path -LiteralPath $statePath)) { Write-Output 'No project Hadoop processes recorded.'; return }
$state = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json
foreach ($entry in $state) {
    $process = Get-Process -Id $entry.id -ErrorAction SilentlyContinue
    if ($process -and $process.ProcessName -eq 'cmd' -and $process.StartTime.ToUniversalTime().ToString('o') -eq $entry.started) {
        & taskkill.exe /PID $entry.id /T /F
        if ($LASTEXITCODE -ne 0) { throw "Could not stop $($entry.role)" }
    }
}
Remove-Item -LiteralPath $statePath
Write-Output 'Project Hadoop processes stopped. HDFS data retained.'
