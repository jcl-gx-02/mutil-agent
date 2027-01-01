@echo off
chcp 65001 >nul
title Agent Hub v3 Launcher
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0start-hub-v3.ps1" -Port 18800 -Background -OpenUI
if errorlevel 1 (
    echo [ERROR] Failed to start Agent Hub. Press any key to close...
    pause >nul
)
