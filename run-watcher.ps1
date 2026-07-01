# Startet den fileshare-Watcher NATIV auf Windows.
# Er liest Dateien aus SHARE_DIR + berechnet SHA256 und spricht NUR mit Temporal
# (kein MinIO/Postgres). Upload/DB laufen weiter im Docker-Stack.
#
# Voraussetzung: der Docker-Stack laeuft (docker compose up -d) und der
# Docker-worker-fileshare ist gestoppt (docker compose stop worker-fileshare),
# damit nicht zwei denselben Ordner verarbeiten.
#
# Aufruf:
#   .\run-watcher.ps1
#   .\run-watcher.ps1 -ShareDir "D:\ein\anderer\ordner"
#   Beenden mit Strg+C.

param(
    [string]$ShareDir = (Join-Path $PSScriptRoot "incoming"),
    [string]$TemporalAddress = "localhost:7233",
    # How this agent reaches the object store for the direct (presigned) upload.
    # No credentials are used -- only a short-lived URL minted by the central.
    [string]$ObjectStoreEndpoint = "http://localhost:9000",
    # Re-verify every file against the store on this interval (plus on startup).
    [string]$ReconcileInterval = "1h"
)

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

# watcher.exe bauen, wenn sie fehlt ODER der Code neuer ist als die exe
# (lokales Go ist ggf. zu alt -> Cross-Compile via Docker). So laeuft nie eine
# veraltete exe.
$exe = Join-Path $PSScriptRoot "worker\watcher.exe"
$src = Join-Path $PSScriptRoot "worker\main.go"
$needBuild = (-not (Test-Path $exe)) -or ((Get-Item $src).LastWriteTime -gt (Get-Item $exe).LastWriteTime)
if ($needBuild) {
    Write-Host "watcher.exe fehlt oder ist veraltet -> baue neu via Docker (golang:1.24) ..."
    docker run --rm -v "${PSScriptRoot}\worker:/src" -w /src `
        -e GOOS=windows -e GOARCH=amd64 golang:1.24-bookworm `
        go build -trimpath -ldflags="-s -w" -o /src/watcher.exe .
}

$env:TEMPORAL_ADDRESS = $TemporalAddress
$env:SHARE_DIR = $ShareDir
$env:S3_PUBLIC_ENDPOINT = $ObjectStoreEndpoint
$env:RECONCILE_INTERVAL = $ReconcileInterval

Write-Host "Starte fileshare-Watcher nativ:"
Write-Host "  SHARE_DIR         = $env:SHARE_DIR"
Write-Host "  TEMPORAL_ADDRESS  = $env:TEMPORAL_ADDRESS"
Write-Host "  S3_PUBLIC_ENDPOINT= $env:S3_PUBLIC_ENDPOINT"
Write-Host "  (Strg+C zum Beenden)"
& ".\worker\watcher.exe" --role=fileshare --watch
