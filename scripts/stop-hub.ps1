<#
.SYNOPSIS
    Gracefully stop Agent Hub (terminating active CLI worker process trees + Feishu bridge + WAL checkpoint)
    and Agent Mail (:8765), falling back to full process-tree kill if unresponsive.
#>
[CmdletBinding()]
param(
    [int]$HubPort = 18800,
    [int]$MailPort = 8765,
    [switch]$KeepMail
)

$ErrorActionPreference = "SilentlyContinue"
$hubRoot = Split-Path -Parent $PSScriptRoot
$controlFile = Join-Path $hubRoot "data\logs\hub-v3.control.json"
$pidFile = Join-Path $hubRoot "data\logs\hub-v3.pid"

# 1) Attempt graceful HTTP shutdown via authenticated local control token
$gracefulOk = $false
$targetPid = $null
if (Test-Path $controlFile) {
    try {
        $ctrl = Get-Content -Path $controlFile -Raw | ConvertFrom-Json
        if ($ctrl.port) { $HubPort = [int]$ctrl.port }
        if ($ctrl.pid) { $targetPid = [int]$ctrl.pid }
        if ($ctrl.token) {
            Write-Host "[Stop Hub] Requesting graceful shutdown on 127.0.0.1:$HubPort..." -ForegroundColor Cyan
            $resp = Invoke-RestMethod `
                -Uri "http://127.0.0.1:$HubPort/api/system/shutdown" `
                -Method Post `
                -Headers @{ "X-Hub-Token" = "$($ctrl.token)"; "Content-Type" = "application/json" } `
                -Body "{}" `
                -TimeoutSec 4
            if ($resp.ok) {
                $gracefulOk = $true
                $stoppedCnt = if ($resp.stopped_runs) { @($resp.stopped_runs).Count } else { 0 }
                Write-Host "[Stop Hub] Graceful shutdown accepted (PID=$($resp.pid), stopped $stoppedCnt active CLI task(s))." -ForegroundColor Green
            }
        }
    } catch {
        Write-Host "[Stop Hub] Graceful endpoint unreachable, using fallback cleanup." -ForegroundColor Yellow
    }
}

# 2) Wait up to 4s for Hub process to exit cleanly
if ($gracefulOk) {
    for ($i = 0; $i -lt 16; $i++) {
        Start-Sleep -Milliseconds 250
        $stillListening = Get-NetTCPConnection -LocalPort $HubPort -State Listen -ErrorAction SilentlyContinue
        if (-not $stillListening) { break }
    }
}

# 3) Fallback: kill full process tree (/T) so no orphaned CLI children remain
$remaining = Get-NetTCPConnection -LocalPort $HubPort -State Listen -ErrorAction SilentlyContinue
foreach ($conn in $remaining) {
    $p = $conn.OwningProcess
    if ($p) {
        Write-Host "[Stop Hub] Force-stopping process tree PID $p on port $HubPort..." -ForegroundColor Yellow
        & taskkill /F /T /PID $p | Out-Null
    }
}
if ($targetPid -and (Get-Process -Id $targetPid -ErrorAction SilentlyContinue)) {
    & taskkill /F /T /PID $targetPid | Out-Null
}
if (Test-Path $controlFile) { Remove-Item -Force $controlFile -ErrorAction SilentlyContinue }
if (Test-Path $pidFile) { Remove-Item -Force $pidFile -ErrorAction SilentlyContinue }

# 4) Optionally stop Agent Mail (:8765)
if (-not $KeepMail) {
    $mailConns = Get-NetTCPConnection -LocalPort $MailPort -State Listen -ErrorAction SilentlyContinue
    foreach ($mc in $mailConns) {
        $mp = $mc.OwningProcess
        if ($mp) {
            Write-Host "[Stop Hub] Stopping Agent Mail PID $mp on port $MailPort..." -ForegroundColor Cyan
            & taskkill /F /T /PID $mp | Out-Null
        }
    }
}

Write-Host "Agent Hub ($HubPort)" $(if (-not $KeepMail) { "& Agent Mail ($MailPort)" } else { "" }) "stopped cleanly." -ForegroundColor Green
