. "$PSScriptRoot\activate.ps1"
$kafkaJarDirectory = Join-Path $env:USERPROFILE '.ivy2.5.2\jars'
$cachedKafkaJars = @(Get-ChildItem -LiteralPath $kafkaJarDirectory -Filter '*.jar' -ErrorAction SilentlyContinue)
$arguments = @('--master', 'local[2]', '--driver-memory', '2g', '--conf', 'spark.ui.port=4040', '--conf', 'spark.executor.heartbeatInterval=60s')
if (($cachedKafkaJars | Where-Object Name -eq 'org.apache.spark_spark-sql-kafka-0-10_2.13-4.3.0.jar').Count -eq 1) {
    $localJarUris = ($cachedKafkaJars | ForEach-Object { 'local:/' + $_.FullName.Replace('\', '/') }) -join ','
    $arguments += @('--jars', $localJarUris, '--driver-class-path', (($cachedKafkaJars.FullName) -join ';'))
} else {
    $arguments += @('--packages', 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0')
}
$arguments += (Join-Path $projectRoot 'services\streaming\main.py')
& "$env:SPARK_HOME\bin\spark-submit.cmd" @arguments
if ($LASTEXITCODE -ne 0) { throw 'Streaming job failed' }
