<#
.SYNOPSIS
    Stops the Hadoop HDFS and Apache Hive Docker Compose stack.
#>
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ComposeFile = Join-Path $ProjectRoot "hadoop\configuration\docker-compose.yml"
$LogDir = Join-Path $ProjectRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir "hadoop_stop.log"

function Write-Log {
    param([string]$Message)
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $line = "[$ts] $Message"
    Write-Output $line
    Add-Content -Path $LogFile -Value $line
}

try {
    Write-Log "Stopping Hadoop HDFS and Hive containers..."
    docker compose -f $ComposeFile down 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose down failed with exit code $LASTEXITCODE"
    }
    Write-Log "Hadoop HDFS & Hive stack stopped successfully."
}
catch {
    Write-Log "ERROR: $_"
    exit 1
}
