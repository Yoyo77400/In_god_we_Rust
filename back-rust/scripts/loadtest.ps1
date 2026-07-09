<#
.SYNOPSIS
    Lance le serveur d'enchères puis un scénario de charge, et arrête le serveur.

.DESCRIPTION
    Démarre `in_god_we_rust` (avec SKIP_MINUTE_ALIGN=1 pour ne pas attendre la
    minute pile), attend qu'il réponde sur /status, exécute le générateur
    `loadtest` avec le scénario demandé, puis arrête le serveur — même en cas
    d'erreur. Les binaires sont construits en release s'ils manquent (ou via -Build).

.PARAMETER Scenario
    Scénario loadtest : throughput | ramp | spike | mixed | soak | integrity | micro.

.PARAMETER Rest
    Options transmises telles quelles à loadtest (ex. --connections 256 --duration 10).

.PARAMETER Fresh
    Vide le dossier data/ avant de démarrer (état propre — recommandé avant integrity).

.PARAMETER Build
    Force `cargo build --release` des deux binaires avant de lancer.

.PARAMETER Url
    Base URL du serveur (défaut http://127.0.0.1:3000).

.EXAMPLE
    .\scripts\loadtest.ps1 throughput --connections 256 --duration 10

.EXAMPLE
    .\scripts\loadtest.ps1 -Fresh integrity --requests 100000 --products 64

.EXAMPLE
    .\scripts\loadtest.ps1 ramp --stages 8,32,64,128,256,512,1024
#>
[CmdletBinding()]
param(
    [Parameter(Position = 0)]
    [string]$Scenario = "throughput",

    [switch]$Fresh,
    [switch]$Build,
    [string]$Url = "http://127.0.0.1:3000",

    [Parameter(ValueFromRemainingArguments = $true)]
    [string[]]$Rest
)

$ErrorActionPreference = "Stop"
# Aligne la console sur l'UTF-8 (accents des messages + sortie du binaire).
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch {}

$backDir = Split-Path -Parent $PSScriptRoot   # scripts/ -> back-rust/
Set-Location $backDir

$server = "target\release\in_god_we_rust.exe"
$loadtest = "target\release\loadtest.exe"

if ($Build -or -not (Test-Path $server) -or -not (Test-Path $loadtest)) {
    Write-Host "==> cargo build --release (server + loadtest)" -ForegroundColor Cyan
    cargo build --release --bin in_god_we_rust --bin loadtest
    if ($LASTEXITCODE -ne 0) { throw "echec de la compilation" }
}

if ($Fresh -and (Test-Path "data")) {
    Write-Host "==> data/ vide (etat propre)" -ForegroundColor Cyan
    Remove-Item "data" -Recurse -Force
}

Write-Host "==> demarrage du serveur ($server)" -ForegroundColor Cyan
$env:SKIP_MINUTE_ALIGN = "1"
if (-not $env:RUST_LOG) { $env:RUST_LOG = "warn" }
$proc = Start-Process -FilePath $server -PassThru -WindowStyle Hidden

try {
    # Attend que le serveur réponde (jusqu'à ~6 s).
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            Invoke-WebRequest -Uri "$Url/status" -TimeoutSec 1 -UseBasicParsing | Out-Null
            $ready = $true
            break
        } catch {
            Start-Sleep -Milliseconds 200
        }
    }
    if (-not $ready) { throw "le serveur n'a pas repondu sur $Url/status" }
    Write-Host "==> serveur pret, lancement du scenario '$Scenario'`n" -ForegroundColor Green

    & $loadtest $Scenario --url $Url @Rest
} finally {
    Write-Host "`n==> arret du serveur" -ForegroundColor Cyan
    if ($proc -and -not $proc.HasExited) {
        Stop-Process -Id $proc.Id -Force
    }
}
