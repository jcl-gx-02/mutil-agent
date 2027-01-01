@echo off
chcp 65001 >nul
title Stop Agent Hub v3
powershell -NoProfile -ExecutionPolicy Bypass -Command ^
  "$ports = @(18800, 8765); foreach ($p in $ports) { Get-NetTCPConnection -LocalPort $p -State Listen -ErrorAction SilentlyContinue | ForEach-Object { Write-Host \"Stopping PID $($_.OwningProcess) on port $p...\"; Stop-Process -Id $_.OwningProcess -Force -ErrorAction SilentlyContinue } }; Write-Host 'Agent Hub (18800) & Agent Mail (8765) stopped.'"
pause
