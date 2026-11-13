. "$PSScriptRoot\activate.ps1"
$forwarded = foreach ($argument in $args) {
    if ([string]$argument -match '=') { '"' + $argument + '"' } else { $argument }
}
& "$env:HADOOP_HOME\bin\hdfs.cmd" @forwarded
if ($LASTEXITCODE -ne 0) { throw "HDFS failed (exit $LASTEXITCODE)" }
