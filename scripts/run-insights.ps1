param([switch]$All, [string]$File, [switch]$Force)
. "$PSScriptRoot\activate.ps1"
$arguments = @('--master', 'local[4]', '--driver-memory', '2g', '--conf', 'spark.sql.files.maxPartitionBytes=33554432', '--conf', 'spark.sql.shuffle.partitions=8', '--conf', 'spark.ui.port=4044', '--conf', 'spark.executor.heartbeatInterval=60s', (Join-Path $projectRoot 'services\insights\main.py'))
if ($All) { $arguments += '--all' }
if ($File) { $arguments += @('--file', $File) }
if ($Force) { $arguments += '--force' }
& "$env:SPARK_HOME\bin\spark-submit.cmd" @arguments
if ($LASTEXITCODE -ne 0) { throw 'Insights enrichment failed' }
