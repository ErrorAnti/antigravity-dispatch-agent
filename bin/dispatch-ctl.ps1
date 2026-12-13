# dispatch-ctl.ps1 — 子代理控制入口：runs / pulse / ask / cancel / quota / check
param(
    [Parameter(Mandatory)]
    [ValidateSet('runs', 'pulse', 'ask', 'cancel', 'quota', 'check')]
    [string]$Action,
    [string]$RunId = '',
    [string]$Group = '',
    [string]$Scope = '',
    [string]$Engine = '',
    [string]$SessionId = '',
    [string]$Question = '',
    [string]$QuestionFile = '',
    [string]$Model = '',
    [string]$Effort = '',
    [string]$Cwd = (Get-Location).Path,
    [int]$TimeoutSec = 120,
    [switch]$NoAsk,
    [int]$AskTimeoutSec = 45,
    [int]$CheckConcurrency = 4,
    [switch]$RunningOnly,
    [switch]$All
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)

$libDir = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\lib\dispatch-agent'))
$ctl = Join-Path $libDir 'ctl.mjs'
if (-not (Test-Path -LiteralPath $ctl)) { throw "未找到控制器: $ctl" }

$nodeArgs = @($ctl, '--action', $Action, '--cwd', $Cwd, '--timeout-sec', [string]$TimeoutSec)
if ($RunId) { $nodeArgs += @('--run-id', $RunId) }
if ($Group) { $nodeArgs += @('--group', $Group) }
if ($Scope) { $nodeArgs += @('--scope', $Scope) }
if ($Engine) { $nodeArgs += @('--engine', $Engine) }
if ($SessionId) { $nodeArgs += @('--session-id', $SessionId) }
if ($Question) { $nodeArgs += @('--question', $Question) }
if ($QuestionFile) { $nodeArgs += @('--question-file', $QuestionFile) }
if ($Model) { $nodeArgs += @('--model', $Model) }
if ($Effort) { $nodeArgs += @('--effort', $Effort) }
if ($NoAsk) { $nodeArgs += '--no-ask' }
if ($AskTimeoutSec -gt 0) { $nodeArgs += @('--ask-timeout-sec', [string]$AskTimeoutSec) }
if ($CheckConcurrency -gt 0) { $nodeArgs += @('--check-concurrency', [string]$CheckConcurrency) }
if ($RunningOnly) { $nodeArgs += '--running-only' }
if ($All) { $nodeArgs += '--all' }

& node @nodeArgs
exit $LASTEXITCODE
