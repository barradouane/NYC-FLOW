. "$PSScriptRoot\activate.ps1"
& "$env:SPARK_HOME\bin\spark-submit.cmd" @args
if ($LASTEXITCODE -ne 0) { throw "Spark failed (exit $LASTEXITCODE)" }
