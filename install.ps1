#!/usr/bin/env pwsh
<#
.SYNOPSIS
  One-click installer for Binance Agent Desk (Windows PowerShell).
.DESCRIPTION
  Creates an isolated .venv, installs Binance Agent Desk with CLI & MCP entrypoints
  (`desk`, `desk-mcp`, `binance-agent-desk`), initializes clean .env and agent configs.
#>
[CmdletBinding()]
param(
    [switch]$WithDev,
    [switch]$SkipSetup,
    [string]$AgentTarget = "all"
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $RepoRoot

Write-Host ""
Write-Host "=== Binance Agent Desk · One-Click Installer (Windows) ===" -ForegroundColor Cyan

# 1. Locate Python >= 3.11
$PyCmd = $null
foreach ($cand in @("python", "python3", "py")) {
    try {
        $ver = & $cand -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}')" 2>$null
        if ($ver -match "^(\d+)\.(\d+)$") {
            $maj = [int]$Matches[1]; $min = [int]$Matches[2]
            if ($maj -gt 3 -or ($maj -eq 3 -and $min -ge 11)) {
                $PyCmd = $cand
                Write-Host "[1/4] Found Python $ver ($cand)" -ForegroundColor Green
                break
            }
        }
    } catch {}
}
if (-not $PyCmd) {
    Write-Error "Python 3.11+ is required. Install from https://www.python.org/downloads/ and re-run."
    exit 1
}

# 2. Create isolated virtual environment
$VenvDir = Join-Path $RepoRoot ".venv"
$VenvPy = Join-Path $VenvDir "Scripts\python.exe"
if (-not (Test-Path $VenvPy)) {
    Write-Host "[2/4] Creating virtual environment in .venv ..."
    & $PyCmd -m venv $VenvDir
} else {
    Write-Host "[2/4] Reusing existing virtual environment (.venv)"
}

# 3. Install package & entrypoints
Write-Host "[3/4] Installing dependencies and CLI/MCP entrypoints ..."
& $VenvPy -m pip install --upgrade pip --quiet
if ($WithDev) {
    & $VenvPy -m pip install -e ".[dev]" --quiet
} else {
    & $VenvPy -m pip install -e "." --quiet
}

# 4. Initialize clean .env & multi-agent adapters
if (-not (Test-Path (Join-Path $RepoRoot ".env"))) {
    Copy-Item (Join-Path $RepoRoot ".env.example") (Join-Path $RepoRoot ".env")
    Write-Host "[4/4] Created safe read-only .env from .env.example (BINANCE_TESTNET=true, ALLOW_TRADING=false)"
} else {
    Write-Host "[4/4] Preserved existing .env"
}

$DeskExe = Join-Path $VenvDir "Scripts\desk.exe"
& $DeskExe agent-init --target $AgentTarget | Out-Null

Write-Host ""
Write-Host "Installation complete!" -ForegroundColor Green
Write-Host "  Activate venv:  .\.venv\Scripts\Activate.ps1"
Write-Host "  Setup wizard:   .\.venv\Scripts\desk.exe setup"
Write-Host "  Health check:   .\.venv\Scripts\desk.exe doctor"
Write-Host "  Start cockpit:  .\.venv\Scripts\desk.exe cockpit --port 8890"
Write-Host "  MCP server:     .\.venv\Scripts\desk-mcp.exe"
Write-Host ""

if (-not $SkipSetup) {
    & $DeskExe setup
}
