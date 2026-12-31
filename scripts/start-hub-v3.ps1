<#
.SYNOPSIS
    Start Agent Hub v3 (Multi-Project Multi-Agent Collaboration Platform).
.PARAMETER Port
    Listening port (default: 18800; kept separate from v2's 18780).
.PARAMETER OpenUI
    Automatically open http://127.0.0.1:<Port> in the default browser.
#>
[CmdletBinding()]
param(
    [int]$Port = 18800,
    [switch]$OpenUI
)

$ErrorActionPreference = "Stop"
$env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path", "User")

$hubRoot = Split-Path -Parent $PSScriptRoot
$serverPy = Join-Path $hubRoot "server.py"

# Check Agent Mail (:8765) health
$mailAlive = $false
try {
    $resp = Invoke-WebRequest -Uri "http://127.0.0.1:8765/health/liveness" -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
    if ($resp.StatusCode -eq 200) { $mailAlive = $true }
} catch {}

if (-not $mailAlive) {
    Write-Host "[Agent Hub v3] Agent Mail (:8765) is offline. Starting standalone Agent Mail..." -ForegroundColor Yellow
    $localMailScript = Join-Path $PSScriptRoot "start-agent-mail.ps1"
    if (Test-Path $localMailScript) {
        Start-Process -FilePath "powershell.exe" -ArgumentList "-NoProfile","-ExecutionPolicy","Bypass","-File",$localMailScript,"-Headless","-Takeover" -WindowStyle Hidden | Out-Null
        Start-Sleep -Seconds 5
    } else {
        Write-Warning "Agent Mail is offline and no startup script was found. Please start 'am serve-http' manually."
    }
} else {
    Write-Host "[Agent Hub v3] Agent Mail (:8765) is online." -ForegroundColor Green
}

$env:HUB_PORT = "$Port"

if ($OpenUI) {
    $url = "http://127.0.0.1:$Port"
    Start-Job -ScriptBlock {
        param($u)
        Start-Sleep -Seconds 2
        Start-Process $u
    } -ArgumentList $url | Out-Null
}

Write-Host "[Agent Hub v3] Starting at http://127.0.0.1:$Port" -ForegroundColor Cyan
python $serverPy
