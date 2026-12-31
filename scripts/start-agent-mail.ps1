<#
.SYNOPSIS
    Standalone Agent Mail (Streamable HTTP) launcher bundled with Agent Hub v3.
    Automatically generates a local 64-char random Bearer Token on first run.
#>
[CmdletBinding()]
param(
    [string]$ServerHost = "127.0.0.1",
    [int]$Port = 8765,
    [string]$EndpointPath = "/mcp/",
    [switch]$Headless,
    [switch]$Takeover,
    [switch]$OpenUI
)

$ErrorActionPreference = "Stop"
$env:Path = [System.Environment]::GetEnvironmentVariable("Path", "Machine") + ";" + [System.Environment]::GetEnvironmentVariable("Path", "User")

$hubRoot = Split-Path -Parent $PSScriptRoot
$dataDir = Join-Path $hubRoot "data"
$hubTokenFile = Join-Path $dataDir ".agent-mail.token"

if ($env:AGENT_MAIL_BEARER_TOKEN) {
    $token = $env:AGENT_MAIL_BEARER_TOKEN.Trim()
} elseif (Test-Path $hubTokenFile) {
    $token = (Get-Content -Path $hubTokenFile -Raw).Trim()
} else {
    New-Item -ItemType Directory -Force -Path $dataDir | Out-Null
    $bytes = New-Object byte[] 32
    $rng = [System.Security.Cryptography.RandomNumberGenerator]::Create()
    $rng.GetBytes($bytes)
    $rng.Dispose()
    $token = ($bytes | ForEach-Object { $_.ToString("x2") }) -join ""
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($hubTokenFile, $token, $utf8NoBom)
    [Environment]::SetEnvironmentVariable("AGENT_MAIL_BEARER_TOKEN", $token, "User")
    Write-Host "[Agent Mail] Generated new random Bearer Token at $hubTokenFile and exported AGENT_MAIL_BEARER_TOKEN." -ForegroundColor Green
}

$env:HTTP_BEARER_TOKEN = $token
$env:AGENT_MAIL_BEARER_TOKEN = $token

$amCmd = Get-Command am -ErrorAction SilentlyContinue
$amExe = if ($amCmd) { $amCmd.Source } else { Join-Path $env:LOCALAPPDATA "Programs\mcp-agent-mail\am.exe" }
if (-not (Test-Path $amExe)) {
    throw "Could not find 'am.exe'. Please install Dicklesworthstone/mcp_agent_mail_rust first."
}

$argsList = @("serve-http", "--host", $ServerHost, "--port", "$Port", "--path", $EndpointPath)
if ($Headless) { $argsList += "--no-tui" }
if ($Takeover) { $argsList += "--takeover" }

Write-Host "[Agent Mail] Starting Streamable HTTP at http://${ServerHost}:${Port}${EndpointPath}" -ForegroundColor Cyan
if ($OpenUI) {
    $mailUiUrl = "http://${ServerHost}:${Port}/mail?token=$token"
    Start-Job -ScriptBlock { param($u); Start-Sleep -Seconds 3; Start-Process $u } -ArgumentList $mailUiUrl | Out-Null
}
& $amExe @argsList
