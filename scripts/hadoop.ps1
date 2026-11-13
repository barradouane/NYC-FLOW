. "$PSScriptRoot\activate.ps1"
& "$env:HADOOP_HOME\bin\hadoop.cmd" @args
if ($LASTEXITCODE -ne 0) { throw "Hadoop failed (exit $LASTEXITCODE)" }
