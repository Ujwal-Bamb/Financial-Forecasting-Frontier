<#
.SYNOPSIS
    Executes Hive DDL and analytical queries against HiveServer2 via Beeline
    and saves actual query outputs to logs/hive_query_outputs.txt.
#>
$ErrorActionPreference = "Stop"

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$LogDir = Join-Path $ProjectRoot "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$OutputFile = Join-Path $LogDir "hive_query_outputs.txt"

function Write-Log {
    param([string]$Message)
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $line = "[$ts] $Message"
    Write-Output $line
}

try {
    Write-Log "Checking bank-hiveserver2 container status..."
    $running = docker inspect -f "{{.State.Running}}" bank-hiveserver2 2>&1
    if ($LASTEXITCODE -ne 0 -or $running -ne "true") {
        throw "Container 'bank-hiveserver2' is not running. Run hadoop/scripts/start_hadoop.ps1 first."
    }

    Write-Log "Waiting for HiveServer2 port 10000 to accept Beeline connections..."
    $retries = 25
    for ($i = 1; $i -le $retries; $i++) {
        docker exec bank-hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW DATABASES;" 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) {
            Write-Log "HiveServer2 is ready."
            break
        }
        if ($i -eq $retries) {
            throw "Timed out waiting for HiveServer2 to accept Beeline connections."
        }
        Start-Sleep -Seconds 4
    }

    "=== HIVE EXECUTION OUTPUT ($(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')) ===" | Set-Content -Path $OutputFile

    Write-Log "Running create_database.sql..."
    "`n--- 1. CREATE DATABASE ---" | Add-Content -Path $OutputFile
    docker exec bank-hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -f /hive/sql/create_database.sql 2>&1 | Tee-Object -FilePath $OutputFile -Append
    if ($LASTEXITCODE -ne 0) { throw "create_database.sql failed." }

    Write-Log "Running create_table.sql..."
    "`n--- 2. CREATE TABLE ---" | Add-Content -Path $OutputFile
    docker exec bank-hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -f /hive/sql/create_table.sql 2>&1 | Tee-Object -FilePath $OutputFile -Append
    if ($LASTEXITCODE -ne 0) { throw "create_table.sql failed." }

    Write-Log "Running analytical_queries.sql..."
    "`n--- 3. ANALYTICAL QUERIES ---" | Add-Content -Path $OutputFile
    docker exec bank-hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -f /hive/sql/analytical_queries.sql 2>&1 | Tee-Object -FilePath $OutputFile -Append
    if ($LASTEXITCODE -ne 0) { throw "analytical_queries.sql failed." }

    Write-Log "All Hive scripts executed successfully. Outputs saved to $OutputFile"
}
catch {
    Write-Log "ERROR: $_"
    exit 1
}
