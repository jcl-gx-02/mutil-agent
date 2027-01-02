<#
.SYNOPSIS
    Start Agent Hub v3 (Multi-Project Multi-Agent Collaboration Platform).
.PARAMETER Port
    Listening port (default: 18800).
.PARAMETER OpenUI
    Automatically open http://127.0.0.1:<Port> in the default browser.
.PARAMETER Background
    Launch Agent Hub as a detached background Windows process (survives closing terminals).
#>
[CmdletBinding()]
param(
    [int]$Port = 18800,
    [switch]$OpenUI,
    [switch]$Background
)

$ErrorActionPreference = "Stop"
$env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path", "User")

$hubRoot = Split-Path -Parent $PSScriptRoot
$serverPy = Join-Path $hubRoot "server.py"
$logDir = Join-Path $hubRoot "data\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

# 1) Check Agent Mail (:8765) health and start if offline
$mailAlive = $false
try {
    $resp = Invoke-WebRequest -Uri "http://127.0.0.1:8765/health/liveness" -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
    if ($resp.StatusCode -eq 200) { $mailAlive = $true }
} catch {}

if (-not $mailAlive) {
    Write-Host "[Agent Hub v3] Agent Mail (:8765) is offline. Starting standalone Agent Mail..." -ForegroundColor Yellow
    $localMailScript = Join-Path $PSScriptRoot "start-agent-mail.ps1"
    if (Test-Path $localMailScript) {
        Start-Process -FilePath "powershell.exe" `
            -ArgumentList "-NoProfile","-ExecutionPolicy","Bypass","-File",$localMailScript,"-Headless","-Takeover" `
            -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $logDir "agent-mail.out.log") `
            -RedirectStandardError (Join-Path $logDir "agent-mail.err.log") | Out-Null
        for ($i = 0; $i -lt 20; $i++) {
            Start-Sleep -Milliseconds 500
            try {
                $chkMail = Invoke-WebRequest -Uri "http://127.0.0.1:8765/health/liveness" -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
                if ($chkMail.StatusCode -eq 200) {
                    Write-Host "[Agent Hub v3] Agent Mail (:8765) is now online." -ForegroundColor Green
                    break
                }
            } catch {}
        }
    } else {
        Write-Warning "Agent Mail is offline and no startup script was found. Please start 'am serve-http' manually."
    }
} else {
    Write-Host "[Agent Hub v3] Agent Mail (:8765) is online." -ForegroundColor Green
}

# 2) Check if Agent Hub is already listening on $Port
$hubAlive = $false
try {
    $hr = Invoke-WebRequest -Uri "http://127.0.0.1:$Port/" -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
    if ($hr.StatusCode -eq 200) { $hubAlive = $true }
} catch {}

if ($hubAlive) {
    Write-Host "[Agent Hub v3] Already running at http://127.0.0.1:$Port" -ForegroundColor Green
    if ($OpenUI) { Start-Process "http://127.0.0.1:$Port" }
    exit 0
}

$env:HUB_PORT = "$Port"

if ($Background) {
    $pyCmd = Get-Command python -ErrorAction SilentlyContinue
    if (-not $pyCmd) { throw "Python not found in PATH." }
    $proc = Start-Process -FilePath $pyCmd.Source `
        -ArgumentList "`"$serverPy`"" `
        -WorkingDirectory $hubRoot `
        -WindowStyle Hidden `
        -PassThru `
        -RedirectStandardOutput (Join-Path $logDir "hub-v3.out.log") `
        -RedirectStandardError (Join-Path $logDir "hub-v3.err.log")
    $proc.Id | Out-File -FilePath (Join-Path $logDir "hub-v3.pid") -Encoding ascii -Force

    for ($i = 0; $i -lt 16; $i++) {
        Start-Sleep -Milliseconds 500
        try {
            $chk = Invoke-WebRequest -Uri "http://127.0.0.1:$Port/" -UseBasicParsing -TimeoutSec 2 -ErrorAction Stop
            if ($chk.StatusCode -eq 200) {
                Write-Host "[Agent Hub v3] Background server online (PID=$($proc.Id)) at http://127.0.0.1:$Port" -ForegroundColor Cyan
                if ($OpenUI) { Start-Process "http://127.0.0.1:$Port" }
                exit 0
            }
        } catch {}
    }
    Write-Warning "Agent Hub started (PID=$($proc.Id)) but did not answer within 8s. Check $logDir\hub-v3.err.log"
    exit 0
}

if ($OpenUI) {
    $url = "http://127.0.0.1:$Port"
    Start-Process -FilePath "powershell.exe" `
        -ArgumentList "-NoProfile","-WindowStyle","Hidden","-Command","Start-Sleep -Seconds 2; Start-Process '$url'" `
        -WindowStyle Hidden | Out-Null
}

Write-Host "[Agent Hub v3] Starting at http://127.0.0.1:$Port" -ForegroundColor Cyan
python $serverPy
