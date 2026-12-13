# dispatch-agent.ps1 — 极薄统一派发入口（库与引擎适配器位于 ~/.local/lib/dispatch-agent/）
# 启动时挂载 Win32 Nested Job Object（不设 KILL_ON_JOB_CLOSE），退出时零轮询汇报残留孤儿进程。
param(
    [Parameter(Mandatory)][string]$Engine,
    [Parameter(Mandatory)][string]$PromptFile,
    [string]$Cwd = (Get-Location).Path,
    [ValidateSet('read', 'write')][string]$Mode = 'read',
    [string]$Model = '',
    [ValidateSet('', 'low', 'medium', 'high', 'xhigh', 'max')][string]$Effort = '',
    [string]$SessionId = '',
    [string]$ContinueFrom = '',
    [string]$RunId = '',
    [string]$Label = '',
    [string]$Scope = '',
    [string]$OutFile = '',
    [string]$TraceFile = '',
    [int]$TimeoutSec = 0,
    [int]$IdleTimeoutSec = 0,
    [int]$MaxNetworkRetries = -1,
    [switch]$Ephemeral,
    [switch]$SkipGitCheck,
    [switch]$Quiet,
    [switch]$NoGuidance,
    [switch]$NoJobWatch
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)

$libDir = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\lib\dispatch-agent'))
$dispatcher = Join-Path $libDir 'dispatch.mjs'
if (-not (Test-Path -LiteralPath $dispatcher)) { throw "未找到调度器: $dispatcher" }

$jobState = $null
$jobWatchScript = Join-Path $libDir 'job-watch.ps1'
if (-not $NoJobWatch -and (Test-Path -LiteralPath $jobWatchScript)) {
    try {
        . $jobWatchScript
        $jobState = Start-BkJobWatch
        if ($jobState -and -not $jobState.Active -and $jobState.Error -ne 0) {
            [Console]::Error.WriteLine("[dispatch] warning: job-watch attach failed (win32=$($jobState.Error)); continuing without orphan tracking")
        }
    } catch {
        [Console]::Error.WriteLine("[dispatch] warning: job-watch init failed ($($_.Exception.Message)); continuing without orphan tracking")
        $jobState = $null
    }
}

$nodeArgs = @(
    $dispatcher,
    '--engine', $Engine,
    '--prompt-file', $PromptFile,
    '--cwd', $Cwd,
    '--mode', $Mode,
    '--timeout-sec', [string]$TimeoutSec,
    '--idle-timeout-sec', [string]$IdleTimeoutSec
)
if ($Model) { $nodeArgs += @('--model', $Model) }
if ($Effort) { $nodeArgs += @('--effort', $Effort) }
if ($SessionId) { $nodeArgs += @('--session-id', $SessionId) }
if ($ContinueFrom) { $nodeArgs += @('--continue-from', $ContinueFrom) }
if ($RunId) { $nodeArgs += @('--run-id', $RunId) }
if ($Label) { $nodeArgs += @('--label', $Label) }
if ($Scope) { $nodeArgs += @('--scope', $Scope) }
if ($OutFile) { $nodeArgs += @('--out-file', $OutFile) }
if ($TraceFile) { $nodeArgs += @('--trace-file', $TraceFile) }
if ($MaxNetworkRetries -ge 0) { $nodeArgs += @('--max-network-retries', [string]$MaxNetworkRetries) }
if ($Ephemeral) { $nodeArgs += '--ephemeral' }
if ($SkipGitCheck) { $nodeArgs += '--skip-git-check' }
if ($Quiet) { $nodeArgs += '--quiet' }
if ($NoGuidance) { $nodeArgs += '--no-guidance' }

$exitCode = 0
try {
    & node @nodeArgs
    $exitCode = $LASTEXITCODE
} finally {
    if ($jobState -and $jobState.Active) {
        $orphans = Complete-BkJobWatch -JobState $jobState
        if ($orphans -and $orphans.Count -gt 0) {
            Write-Output ""
            Write-Output "[orphan-processes] count=$($orphans.Count) (alive after subagent exited; NOT auto-killed)"
            foreach ($o in $orphans) {
                Write-Output "- pid=$($o.Pid) name=$($o.Name) cmd=$($o.Cmd)"
            }
        }
    }
}

exit $exitCode
