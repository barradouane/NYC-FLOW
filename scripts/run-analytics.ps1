. "$PSScriptRoot\activate.ps1"
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master 'local[2]' --driver-memory 2g --conf spark.sql.shuffle.partitions=4 --conf spark.ui.port=4043 --conf spark.executor.heartbeatInterval=60s --conf spark.sql.inMemoryColumnarStorage.batchSize=1000 --conf spark.sql.parquet.columnarReaderBatchSize=1024 --conf spark.sql.files.maxPartitionBytes=33554432 (Join-Path $projectRoot 'services\analytics\main.py')
if ($LASTEXITCODE -ne 0) { throw 'Spark analytics failed' }
