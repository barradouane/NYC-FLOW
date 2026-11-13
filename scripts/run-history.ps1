param([switch]$All, [string]$File, [switch]$Force, [string]$StartMonth, [string]$EndMonth)
. "$PSScriptRoot\activate.ps1"
$arguments = @('--master', 'local[4]', '--driver-memory', '2g', '--conf', 'spark.sql.files.maxPartitionBytes=33554432', '--conf', 'spark.sql.shuffle.partitions=8', '--conf', 'spark.ui.port=4041', '--conf', 'spark.executor.heartbeatInterval=60s', (Join-Path $projectRoot 'services\historical\main.py'), '--hdfs', 'hdfs://127.0.0.1:9000')
if ($All) { $arguments += '--all' }
if ($File) { $arguments += @('--file', $File) }
if ($Force) { $arguments += '--force' }
if ($StartMonth) { $arguments += @('--start-month', $StartMonth) }
if ($EndMonth) { $arguments += @('--end-month', $EndMonth) }
& "$env:SPARK_HOME\bin\spark-submit.cmd" @arguments
if ($LASTEXITCODE -ne 0) { throw 'Historical job failed' }
