[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$InstallDir
)

$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'
# Windows PowerShell 5.1 may default to older TLS protocols. GitHub requires TLS 1.2+.
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$hadoopVersion = '3.4.1'
$releaseTag = "hadoop-$hadoopVersion"
$apiUrl = "https://api.github.com/repos/zehelh/winutils/releases/tags/$releaseTag"
$headers = @{
    'Accept' = 'application/vnd.github+json'
    'User-Agent' = 'HW6-PySpark-Windows-Setup'
}

$targetExe = Join-Path $InstallDir 'bin\winutils.exe'
if (Test-Path -LiteralPath $targetExe -PathType Leaf) {
    Write-Host "Hadoop $hadoopVersion Windows tools are already installed: $targetExe"
    exit 0
}

Write-Host "Requesting Hadoop $hadoopVersion Windows native tools from the release page..."
Write-Host "Source: https://github.com/zehelh/winutils/releases/tag/$releaseTag"

$tempRoot = Join-Path $env:TEMP ("hw6-hadoop-" + [Guid]::NewGuid().ToString('N'))
$archivePath = Join-Path $tempRoot 'hadoop-native.zip'
$extractDir = Join-Path $tempRoot 'extracted'

try {
    New-Item -ItemType Directory -Path $tempRoot -Force | Out-Null

    $release = Invoke-RestMethod -Uri $apiUrl -Headers $headers -Method Get -TimeoutSec 45
    $assets = @($release.assets | Where-Object {
        $_.name -match '\.zip$' -and $_.name -notmatch 'full|tarball'
    })

    if ($assets.Count -eq 0) {
        throw "The GitHub release '$releaseTag' does not contain a native ZIP asset."
    }

    $asset = $assets | Where-Object { $_.name -match [regex]::Escape($hadoopVersion) } | Select-Object -First 1
    if ($null -eq $asset) {
        $asset = $assets | Select-Object -First 1
    }

    Write-Host "Downloading asset: $($asset.name)"
    Invoke-WebRequest -Uri $asset.browser_download_url -Headers @{ 'User-Agent' = 'HW6-PySpark-Windows-Setup' } -OutFile $archivePath -UseBasicParsing -TimeoutSec 180

    if (-not (Test-Path -LiteralPath $archivePath -PathType Leaf)) {
        throw 'The Hadoop ZIP archive was not downloaded.'
    }

    # Verify the archive when GitHub publishes its SHA-256 digest in release metadata.
    $digestProperty = $asset.PSObject.Properties['digest']
    if ($null -ne $digestProperty -and $asset.digest -match '^sha256:([0-9a-fA-F]{64})$') {
        $expectedHash = $Matches[1].ToLowerInvariant()
        $actualHash = (Get-FileHash -LiteralPath $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actualHash -ne $expectedHash) {
            throw 'SHA-256 verification failed for the downloaded Hadoop ZIP.'
        }
        Write-Host 'SHA-256 checksum verified.'
    }
    else {
        Write-Warning 'GitHub did not publish a SHA-256 digest for this asset; download was obtained from the HTTPS GitHub release URL.'
    }

    New-Item -ItemType Directory -Path $extractDir -Force | Out-Null
    Expand-Archive -LiteralPath $archivePath -DestinationPath $extractDir -Force

    $winutils = Get-ChildItem -LiteralPath $extractDir -Filter 'winutils.exe' -File -Recurse | Select-Object -First 1
    if ($null -eq $winutils) {
        throw 'winutils.exe was not found inside the downloaded Hadoop archive.'
    }

    $sourceBin = $winutils.Directory.FullName
    $targetBin = Join-Path $InstallDir 'bin'
    New-Item -ItemType Directory -Path $targetBin -Force | Out-Null
    Get-ChildItem -LiteralPath $sourceBin -Force | Copy-Item -Destination $targetBin -Recurse -Force

    if (-not (Test-Path -LiteralPath $targetExe -PathType Leaf)) {
        throw "Installation did not produce the expected file: $targetExe"
    }

    Write-Host "Installed winutils.exe: $targetExe"
    foreach ($dll in @('hadoop.dll', 'hdfs.dll')) {
        $dllPath = Join-Path $targetBin $dll
        if (Test-Path -LiteralPath $dllPath -PathType Leaf) {
            Write-Host "Installed $dll"
        }
        else {
            Write-Warning "$dll was not included in the release ZIP. Spark can still try to use winutils.exe; native-library warnings may remain."
        }
    }

    Write-Host "Hadoop $hadoopVersion Windows tools are ready."
}
catch {
    Write-Error $_
    exit 1
}
finally {
    if (Test-Path -LiteralPath $tempRoot) {
        Remove-Item -LiteralPath $tempRoot -Recurse -Force -ErrorAction SilentlyContinue
    }
}
