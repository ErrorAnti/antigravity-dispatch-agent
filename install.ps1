<#
.SYNOPSIS
Install dispatch-agent scripts into ~/.local/bin and ~/.local/lib/dispatch-agent.
#>
[CmdletBinding()]
param(
    [switch]$Force
)

$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$binDest = Join-Path $env:USERPROFILE ".local\bin"
$libDest = Join-Path $env:USERPROFILE ".local\lib\dispatch-agent"

New-Item -ItemType Directory -Force -Path $binDest, $libDest | Out-Null

Copy-Item -Path (Join-Path $repoRoot "bin\*.ps1") -Destination $binDest -Force:$Force
Copy-Item -Path (Join-Path $repoRoot "lib\*") -Destination $libDest -Recurse -Force:$Force

Write-Host "Installed dispatch-agent to:" -ForegroundColor Green
Write-Host "  Bin: $binDest"
Write-Host "  Lib: $libDest"
Write-Host ""
Write-Host "Make sure '$binDest' is in your PATH, or invoke scripts directly via pwsh -NoProfile -File." -ForegroundColor Cyan
