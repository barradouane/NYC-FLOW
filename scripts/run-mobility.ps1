. "$PSScriptRoot\activate.ps1"
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master 'local[4]' --driver-memory 2g --conf spark.ui.port=4045 --conf spark.executor.heartbeatInterval=60s --conf spark.sql.shuffle.partitions=8 --conf spark.sql.files.maxPartitionBytes=33554432 (Join-Path $projectRoot 'services\mobility\main.py')
if ($LASTEXITCODE -ne 0) { throw 'Spark mobility aggregation failed' }
