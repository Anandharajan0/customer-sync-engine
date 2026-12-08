param(
    [ValidateSet("init", "start", "stop", "status", "reset")]
    [string]$Action = "status",
    [int]$Port = 55432
)

$ErrorActionPreference = "Stop"
$PgBin = "C:\Users\rajan\tools\pgsql\bin"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$DataDir = Join-Path $RepoRoot "pgdata"
$LogFile = Join-Path $RepoRoot "logs\postgres.log"

if (-not (Test-Path "$PgBin\pg_ctl.exe")) {
    throw "PostgreSQL binaries not found at $PgBin"
}

New-Item -ItemType Directory -Force -Path (Split-Path $LogFile) | Out-Null

switch ($Action) {
    "init" {
        if (-not (Test-Path $DataDir)) {
            $pwFile = Join-Path $env:TEMP "syncit_pgpw.txt"
            [System.IO.File]::WriteAllText($pwFile, "postgres`n")
            try {
                & "$PgBin\initdb.exe" -D $DataDir -U postgres --auth=scram-sha-256 --encoding=UTF8 --locale=C --pwfile=$pwFile
                if ($LASTEXITCODE -ne 0) { throw "initdb failed" }
            } finally {
                Remove-Item $pwFile -Force -ErrorAction SilentlyContinue
            }
            Add-Content -Path (Join-Path $DataDir "postgresql.conf") -Value @"
port = $Port
listen_addresses = '127.0.0.1'
max_connections = 100
shared_buffers = 128MB
synchronous_commit = on
logging_collector = off
"@
        }
        Write-Host "PostgreSQL data directory ready at $DataDir"
    }
    "start" {
        if (-not (Test-Path $DataDir)) {
            & $PSCommandPath -Action init -Port $Port
        }
        & "$PgBin\pg_ctl.exe" -D $DataDir -l $LogFile -o "-p $Port" status 2>$null
        if ($LASTEXITCODE -ne 0) {
            & "$PgBin\pg_ctl.exe" -D $DataDir -l $LogFile -o "-p $Port" -w start
            if ($LASTEXITCODE -ne 0) { throw "pg_ctl start failed" }
        }
        & "$PgBin\pg_isready.exe" -h 127.0.0.1 -p $Port -U postgres
    }
    "stop" {
        if (Test-Path $DataDir) {
            & "$PgBin\pg_ctl.exe" -D $DataDir -m fast -w stop
        }
    }
    "status" {
        if (Test-Path $DataDir) {
            & "$PgBin\pg_ctl.exe" -D $DataDir status
            & "$PgBin\pg_isready.exe" -h 127.0.0.1 -p $Port -U postgres
        } else {
            Write-Host "PostgreSQL cluster not initialized at $DataDir"
        }
    }
    "reset" {
        if (Test-Path $DataDir) {
            & "$PgBin\pg_ctl.exe" -D $DataDir -m immediate -w stop 2>$null
            Remove-Item -Recurse -Force $DataDir
        }
        & $PSCommandPath -Action init -Port $Port
    }
}
