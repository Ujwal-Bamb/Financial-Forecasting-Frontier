<#
.SYNOPSIS
    Starts the Hadoop HDFS and Apache Hive Docker Compose stack.
#>
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$ComposeFile = Join-Path $ProjectRoot "hadoop\configuration\docker-compose.yml"
$LogDir = Join-Path $ProjectRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir "hadoop_start.log"

function Write-Log {
    param([string]$Message)
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $line = "[$ts] $Message"
    Write-Output $line
    Add-Content -Path $LogFile -Value $line
}

try {
    Write-Log "Checking Docker daemon availability..."
    docker info | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Docker daemon is not running. Please start Docker Desktop."
    }

    Write-Log "Starting Hadoop HDFS (NameNode, DataNode) and HiveServer2 via Docker Compose..."
    docker compose -f $ComposeFile up -d 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose up failed with exit code $LASTEXITCODE"
    }

    Write-Log "Waiting for NameNode to leave safe mode..."
    $retries = 20
    for ($i = 1; $i -le $retries; $i++) {
        $safeMode = docker exec bank-namenode hdfs dfsadmin -safemode get 2>&1
        if ($LASTEXITCODE -eq 0 -and $safeMode -match "Safe mode is OFF") {
            Write-Log "NameNode is ready (Safe mode is OFF)."
            break
        }
        if ($i -eq $retries) {
            throw "Timed out waiting for NameNode safe mode to turn OFF. Last output: $safeMode"
        }
        Start-Sleep -Seconds 3
    }

    Write-Log "HDFS and Hive containers status:"
    docker compose -f $ComposeFile ps 2>&1 | Tee-Object -FilePath $LogFile -Append
    Write-Log "Hadoop HDFS & Hive stack started successfully."
}
catch {
    Write-Log "ERROR: $_"
    exit 1
}
