$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path $PSScriptRoot -Parent
$settingsPath = Join-Path $projectRoot 'tools.local.json'
if (!(Test-Path -LiteralPath $settingsPath)) { throw 'Run scripts/install-tools.ps1 first.' }
$settings = Get-Content -LiteralPath $settingsPath -Raw | ConvertFrom-Json
$fso = New-Object -ComObject Scripting.FileSystemObject
$env:JAVA_HOME = $fso.GetFolder($settings.javaHome).ShortPath
$env:SPARK_HOME = $settings.sparkHome
$env:HADOOP_HOME = $settings.hadoopHome
$env:HADOOP_CONF_DIR = Join-Path $projectRoot 'config\hadoop'
$env:SPARK_CONF_DIR = Join-Path $projectRoot 'config\spark'
$env:SPARK_LOCAL_IP = '127.0.0.1'
$venvPython = Join-Path $projectRoot '.venv\Scripts\python.exe'
$env:PYSPARK_PYTHON = if (Test-Path -LiteralPath $venvPython) { $venvPython } else { (Get-Command python.exe).Source }
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:HADOOP_LOG_DIR = Join-Path $projectRoot '.runtime\logs'
$env:SPARK_LOCAL_DIRS = Join-Path $projectRoot '.runtime\spark'
$env:TRAFFIC_PROJECT_ROOT = $projectRoot
$env:PYTHONPATH = "$projectRoot\src;$projectRoot"
$env:Path = "$env:JAVA_HOME\bin;$env:SPARK_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"
New-Item -ItemType Directory -Force -Path $env:HADOOP_LOG_DIR, $env:SPARK_LOCAL_DIRS | Out-Null
