<#
.SYNOPSIS
    Local quality gate for Agent Hub (mirrors GitHub Actions CI + optional Alibaba Open Code Review preview).
.PARAMETER WithOCR
    Also run Alibaba Open Code Review (`ocr review --preview`) to inspect changed files.
#>
[CmdletBinding()]
param(
    [switch]$WithOCR
)

$ErrorActionPreference = "Stop"
$hubRoot = Split-Path -Parent $PSScriptRoot
Push-Location $hubRoot
try {
    Write-Host "[1/5] Running unit & security tests..." -ForegroundColor Cyan
    python -m unittest discover -s tests -v
    if ($LASTEXITCODE -ne 0) { throw "Unit tests failed" }

    Write-Host "[2/5] Checking static/app.js syntax..." -ForegroundColor Cyan
    node --check static/app.js
    if ($LASTEXITCODE -ne 0) { throw "JS syntax check failed" }

    if (Get-Command uvx -ErrorAction SilentlyContinue) {
        Write-Host "[3/5] Running Ruff high-signal checks..." -ForegroundColor Cyan
        uvx ruff check --select F,B,S,ASYNC,PLW,RUF059,SIM110,SIM118 --ignore S603,S110,S101,S608,S310,S607,S104 db.py mail_client.py project_ops.py workers.py feishu_bot.py server.py
        if ($LASTEXITCODE -ne 0) { throw "Ruff check failed" }

        Write-Host "[4/5] Running Mypy type checks..." -ForegroundColor Cyan
        uvx mypy --ignore-missing-imports db.py mail_client.py project_ops.py workers.py feishu_bot.py server.py tests/test_hub_core.py
        if ($LASTEXITCODE -ne 0) { throw "Mypy check failed" }

        Write-Host "[5/5] Running Bandit security scan..." -ForegroundColor Cyan
        uvx bandit -r db.py mail_client.py project_ops.py workers.py feishu_bot.py server.py -ll -s B608,B310,B104
        if ($LASTEXITCODE -ne 0) { throw "Bandit check failed" }
    } else {
        Write-Warning "uvx not found; skipping Ruff/Mypy/Bandit."
    }

    if ($WithOCR) {
        Write-Host "[Bonus] Running Alibaba Open Code Review preview..." -ForegroundColor Cyan
        npx --yes @alibaba-group/open-code-review review --preview
    }

    Write-Host "`nAll quality checks passed!" -ForegroundColor Green
} finally {
    Pop-Location
}
