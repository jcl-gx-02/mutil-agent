@echo off
chcp 65001 >nul
title Stop Agent Hub v3
powershell -NoProfile -ExecutionPolicy Bypass -File "%~dp0stop-hub.ps1"
pause
