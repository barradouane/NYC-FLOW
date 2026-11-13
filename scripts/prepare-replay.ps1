param([Parameter(Mandatory=$true)][string]$RunId, [switch]$RefreshExisting)
. "$PSScriptRoot\activate.ps1"
$arguments = @('--driver-memory', '1g', '--conf', 'spark.ui.port=4042', '--conf', 'spark.executor.heartbeatInterval=60s', (Join-Path $projectRoot 'services\replay\prepare.py'), '--run-id', $RunId)
if ($RefreshExisting) { $arguments += '--refresh-existing' }
& "$env:SPARK_HOME\bin\spark-submit.cmd" @arguments
if ($LASTEXITCODE -ne 0) { throw 'Simulation preparation failed' }
