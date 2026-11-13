. "$PSScriptRoot\activate.ps1"
$runtime = Join-Path $projectRoot '.runtime'
$statePath = Join-Path $runtime 'hadoop-processes.json'
if (Test-Path -LiteralPath $statePath) {
    $oldState = Get-Content -LiteralPath $statePath -Raw | ConvertFrom-Json
    foreach ($entry in $oldState) {
        $running = Get-Process -Id $entry.id -ErrorAction SilentlyContinue
        if ($running -and $running.StartTime.ToUniversalTime().ToString('o') -eq $entry.started) {
            throw 'Hadoop is already running. Use stop-hadoop.ps1 first.'
        }
    }
}
$nameDir = Join-Path $runtime 'hadoop\namenode'
$versionFile = Join-Path $nameDir 'current\VERSION'
$hdfsCmd = Join-Path $env:HADOOP_HOME 'bin\hdfs.cmd'
if (!(Test-Path -LiteralPath $versionFile)) {
    if ((Test-Path -LiteralPath $nameDir) -and (Get-ChildItem -LiteralPath $nameDir -Force)) {
        throw "Refusing to format nonempty NameNode directory: $nameDir"
    }
    $format = Start-Process -FilePath $env:ComSpec -ArgumentList "/d /s /c `"`"$hdfsCmd`" namenode -format -nonInteractive`"" -WindowStyle Hidden -WorkingDirectory $projectRoot -RedirectStandardOutput (Join-Path $env:HADOOP_LOG_DIR 'format.stdout.log') -RedirectStandardError (Join-Path $env:HADOOP_LOG_DIR 'format.stderr.log') -Wait -PassThru
    if ($format.ExitCode -ne 0) { throw "Initial HDFS format failed. Inspect $env:HADOOP_LOG_DIR\format.stderr.log" }
}
$state = @()
foreach ($role in @('namenode', 'datanode')) {
    $process = Start-Process -FilePath $env:ComSpec -ArgumentList "/d /s /c `"`"$hdfsCmd`" $role`"" -WindowStyle Hidden -WorkingDirectory $projectRoot -RedirectStandardOutput (Join-Path $env:HADOOP_LOG_DIR "$role.stdout.log") -RedirectStandardError (Join-Path $env:HADOOP_LOG_DIR "$role.stderr.log") -PassThru
    $state += [ordered]@{ role = $role; id = $process.Id; started = $process.StartTime.ToUniversalTime().ToString('o') }
    ConvertTo-Json -InputObject @($state) | Set-Content -LiteralPath $statePath -Encoding UTF8
}
$ready = $false
for ($attempt = 0; $attempt -lt 45; $attempt++) {
    Start-Sleep -Seconds 1
    try {
        $health = Invoke-RestMethod -Uri 'http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState' -TimeoutSec 2
        if ($health.beans[0].NumLiveDataNodes -ge 1) { $ready = $true; break }
    } catch { }
}
if (!$ready) { throw "HDFS not ready. Inspect $env:HADOOP_LOG_DIR and run stop-hadoop.ps1 before retrying." }
& $hdfsCmd dfsadmin -safemode wait
if ($LASTEXITCODE -ne 0) { throw 'Could not wait for HDFS safe mode to end' }
& $hdfsCmd dfs -mkdir -p /nyc-traffic/raw /nyc-traffic/processed /nyc-traffic/checkpoints
if ($LASTEXITCODE -ne 0) { throw 'HDFS directory creation failed' }
Write-Output 'HDFS ready: hdfs://127.0.0.1:9000 | UI: http://127.0.0.1:9870'
