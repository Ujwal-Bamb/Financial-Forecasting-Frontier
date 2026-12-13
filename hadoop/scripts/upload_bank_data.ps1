<#
.SYNOPSIS
    Creates /banking_project/raw/ in HDFS, uploads data/raw/bank.csv, and verifies the upload.
#>
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$LocalCsv = Join-Path $ProjectRoot "data\raw\bank.csv"
$LogDir = Join-Path $ProjectRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$LogFile = Join-Path $LogDir "hdfs_upload.log"

function Write-Log {
    param([string]$Message)
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $line = "[$ts] $Message"
    Write-Output $line
    Add-Content -Path $LogFile -Value $line
}

try {
    if (-not (Test-Path $LocalCsv)) {
        throw "Local dataset not found at $LocalCsv"
    }

    Write-Log "Verifying bank-namenode container is running..."
    $running = docker inspect -f "{{.State.Running}}" bank-namenode 2>&1
    if ($LASTEXITCODE -ne 0 -or $running -ne "true") {
        throw "Container 'bank-namenode' is not running. Run hadoop/scripts/start_hadoop.ps1 first."
    }

    Write-Log "Creating HDFS directory /banking_project/raw/..."
    docker exec bank-namenode hdfs dfs -mkdir -p /banking_project/raw/ 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create HDFS directory /banking_project/raw/"
    }

    Write-Log "Uploading /data/raw/bank.csv to HDFS /banking_project/raw/bank.csv..."
    docker exec bank-namenode hdfs dfs -put -f /data/raw/bank.csv /banking_project/raw/bank.csv 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to upload bank.csv to HDFS"
    }

    Write-Log "Listing HDFS directory /banking_project/raw/..."
    docker exec bank-namenode hdfs dfs -ls /banking_project/raw/ 2>&1 | Tee-Object -FilePath $LogFile -Append
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to list /banking_project/raw/"
    }

    Write-Log "Verifying HDFS file readability (first 5 lines)..."
    docker exec bank-namenode hdfs dfs -cat /banking_project/raw/bank.csv | Select-Object -First 5 | Tee-Object -FilePath $LogFile -Append

    Write-Log "Verifying HDFS line count..."
    $lineCount = docker exec bank-namenode bash -c "hdfs dfs -cat /banking_project/raw/bank.csv | wc -l"
    Write-Log "HDFS bank.csv line count: $lineCount"

    Write-Log "HDFS upload and verification completed successfully."
}
catch {
    Write-Log "ERROR: $_"
    exit 1
}
