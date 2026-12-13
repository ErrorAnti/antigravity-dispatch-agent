# dispatch-ctl.ps1 — 子代理控制入口：runs / pulse / ask / cancel / quota / check / stats / wait
param(
    [Parameter(Mandatory)]
    [ValidateSet('runs', 'pulse', 'ask', 'cancel', 'quota', 'check', 'stats', 'wait')]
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
    $TimeoutSec = 120,
    [switch]$NoAsk,
    [int]$AskTimeoutSec = 45,
    [int]$CheckConcurrency = 4,
    [switch]$RunningOnly,
    [switch]$All,
    [string]$Mode = '',
    $AfterDone = 0,
    $AlphaSec = 300,
    [switch]$Any
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)

$libDir = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\lib\dispatch-agent'))
$ctl = Join-Path $libDir 'ctl.mjs'
if (-not (Test-Path -LiteralPath $ctl)) { throw "未找到控制器: $ctl" }

# Validate before integer conversion so PowerShell cannot round fractional cursors.
if ($Action -eq 'wait') {
    if (-not $PSBoundParameters.ContainsKey('TimeoutSec')) { $TimeoutSec = 1800 }
    try {
        if ([string]$AfterDone -notmatch '^\d+$' -or [string]$TimeoutSec -notmatch '^\d+$') { throw 'integer required' }
        $AfterDone = [int]$AfterDone
        $TimeoutSec = [int]$TimeoutSec
        $AlphaSec = [double]::Parse([string]$AlphaSec, [Globalization.NumberStyles]::Float, [Globalization.CultureInfo]::InvariantCulture)
    } catch {
        Write-Output '[ctl] status=error | code=INVALID_ARGS | detail=Invalid wait parameters.'
        exit 2
    }
} else {
    $TimeoutSec = [int]$TimeoutSec
}
$nodeArgs = @($ctl, '--action', $Action, '--cwd', $Cwd, '--timeout-sec', [string]$TimeoutSec)
if ($Action -eq 'wait') {
    $nodeArgs += @('--after-done', [string]$AfterDone, '--alpha-sec', $AlphaSec.ToString('R', [Globalization.CultureInfo]::InvariantCulture))
    if ($Any) { $nodeArgs += '--any' }
}
if ($Mode) { $nodeArgs += @('--mode', $Mode) }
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
