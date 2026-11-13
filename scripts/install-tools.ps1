$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
$projectRoot = Split-Path $PSScriptRoot -Parent
$cache = Join-Path $projectRoot '.downloads'
$installRoot = 'C:\BigData\tools'
New-Item -ItemType Directory -Force -Path $cache, $installRoot | Out-Null

function Get-VerifiedDownload($Url, $Target, $Algorithm, $Expected, $Size) {
    if (!(Test-Path -LiteralPath $Target)) {
        & python (Join-Path $PSScriptRoot 'download_parts.py') $Url $Target $Size
        if ($LASTEXITCODE -ne 0) { throw "Download failed: $Url" }
    }
    $actual = (Get-FileHash -LiteralPath $Target -Algorithm $Algorithm).Hash
    if ($actual -ne $Expected) { throw "Checksum mismatch: $Target" }
}

Write-Output 'Downloading and verifying Temurin JDK 17...'
$assets = Invoke-RestMethod 'https://api.adoptium.net/v3/assets/latest/17/hotspot?architecture=x64&image_type=jdk&os=windows&vendor=eclipse'
$asset = $assets[0]
$javaArchive = Join-Path $cache $asset.binary.package.name
Get-VerifiedDownload $asset.binary.package.link $javaArchive 'SHA256' $asset.binary.package.checksum $asset.binary.package.size
$javaHome = Join-Path $installRoot $asset.release_name
if (!(Test-Path -LiteralPath (Join-Path $javaHome 'bin\java.exe'))) {
    Expand-Archive -LiteralPath $javaArchive -DestinationPath $installRoot
}

Write-Output 'Downloading and verifying Apache Hadoop 3.5.0...'
$hadoopArchive = Join-Path $cache 'hadoop-3.5.0.tar.gz'
$checksumText = Invoke-RestMethod 'https://downloads.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz.sha512'
$checksum = [regex]::Match($checksumText, '[a-fA-F0-9]{128}').Value
if (!$checksum) { throw 'Missing Hadoop checksum' }
Get-VerifiedDownload 'https://dlcdn.apache.org/hadoop/common/hadoop-3.5.0/hadoop-3.5.0.tar.gz' $hadoopArchive 'SHA512' $checksum 581280703
$hadoopHome = Join-Path $installRoot 'hadoop-3.5.0'
$hadoopMarker = Join-Path $hadoopHome '.windows-extracted'
if (!(Test-Path -LiteralPath $hadoopMarker)) {
    # Linux .so symbolic links cannot be created on a standard Windows account.
    & tar.exe -xzf $hadoopArchive --exclude=hadoop-3.5.0/lib/native -C $installRoot
    if ($LASTEXITCODE -ne 0) { throw 'Hadoop extraction failed' }
    New-Item -ItemType File -Path $hadoopMarker -Force | Out-Null
}

# Windows helpers already installed on this PC; absent from the Apache archive.
foreach ($nativeFile in @('winutils.exe', 'hadoop.dll')) {
    $nativeSource = Join-Path 'C:\hadoop\bin' $nativeFile
    $nativeTarget = Join-Path $hadoopHome "bin\$nativeFile"
    if (!(Test-Path -LiteralPath $nativeTarget)) {
        if (!(Test-Path -LiteralPath $nativeSource)) { throw "Missing Windows helper: $nativeSource" }
        Copy-Item -LiteralPath $nativeSource -Destination $nativeTarget
    }
}
$configDir = Join-Path $projectRoot 'config\hadoop'
New-Item -ItemType Directory -Force -Path $configDir | Out-Null
Get-ChildItem -LiteralPath (Join-Path $hadoopHome 'etc\hadoop') -File | ForEach-Object {
    $targetConfig = Join-Path $configDir $_.Name
    if (!(Test-Path -LiteralPath $targetConfig)) { Copy-Item -LiteralPath $_.FullName -Destination $targetConfig }
}

Write-Output 'Installing existing Apache Spark 4.3.0...'
$sparkHome = Join-Path $installRoot 'spark-4.3.0-bin-hadoop3'
$existingSpark = 'C:\spark-4.3.0-bin-hadoop3\spark-4.3.0-bin-hadoop3'
if (!(Test-Path -LiteralPath (Join-Path $sparkHome 'bin\spark-submit.cmd'))) {
    Copy-Item -LiteralPath $existingSpark -Destination $sparkHome -Recurse
}

$settings = [ordered]@{ javaHome = $javaHome; sparkHome = $sparkHome; hadoopHome = $hadoopHome }
$settings | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $projectRoot 'tools.local.json') -Encoding UTF8
$evidenceDir = Join-Path $projectRoot '.runtime\verification'
New-Item -ItemType Directory -Force -Path $evidenceDir | Out-Null
[ordered]@{
    installedAt = (Get-Date).ToString('o')
    javaArchive = $asset.binary.package.name
    javaSHA256 = $asset.binary.package.checksum
    hadoopSHA512 = $checksum
    windowsHelpers = @(Get-FileHash -Algorithm SHA256 -LiteralPath (Join-Path $hadoopHome 'bin\winutils.exe'), (Join-Path $hadoopHome 'bin\hadoop.dll') | Select-Object Path, Hash)
} | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath (Join-Path $evidenceDir 'installation.json') -Encoding UTF8
Write-Output ($settings | ConvertTo-Json)
