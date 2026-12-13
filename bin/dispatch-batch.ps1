# dispatch-batch.ps1 — 极薄批量派发入口（清单校验、组级 Job Object、并发调度位于 ~/.local/lib/dispatch-agent/batch.mjs）
# 启动时挂载一个组级 Win32 Nested Job Object（不设 KILL_ON_JOB_CLOSE），退出时零轮询汇报残留孤儿进程。
param(
    [Parameter(Mandatory)][string]$Manifest,
    [string]$Group = '',
    [string]$Scope = '',
    [int]$Concurrency = -1,
    [switch]$Quiet,
    [switch]$NoJobWatch
)

$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false)
[Console]::InputEncoding = [System.Text.UTF8Encoding]::new($false)
$OutputEncoding = [System.Text.UTF8Encoding]::new($false)

$libDir = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\lib\dispatch-agent'))
$batchRunner = Join-Path $libDir 'batch.mjs'
if (-not (Test-Path -LiteralPath $batchRunner)) { throw "未找到批量调度器: $batchRunner" }

$jobState = $null
$jobWatchScript = Join-Path $libDir 'job-watch.ps1'
if (-not $NoJobWatch -and (Test-Path -LiteralPath $jobWatchScript)) {
    try {
        . $jobWatchScript
        $jobState = Start-BkJobWatch
        if ($jobState -and -not $jobState.Active -and $jobState.Error -ne 0) {
            [Console]::Error.WriteLine("[dispatch-batch] warning: job-watch attach failed (win32=$($jobState.Error)); continuing without orphan tracking")
        }
    } catch {
        [Console]::Error.WriteLine("[dispatch-batch] warning: job-watch init failed ($($_.Exception.Message)); continuing without orphan tracking")
        $jobState = $null
    }
}

$nodeArgs = @($batchRunner, '--manifest', $Manifest)
if ($Group) { $nodeArgs += @('--group', $Group) }
if ($Scope) { $nodeArgs += @('--scope', $Scope) }
if ($Concurrency -ge 0) { $nodeArgs += @('--concurrency', [string]$Concurrency) }
if ($Quiet) { $nodeArgs += '--quiet' }

$exitCode = 0
try {
    & node @nodeArgs
    $exitCode = $LASTEXITCODE
} finally {
    if ($jobState -and $jobState.Active) {
        $orphans = Complete-BkJobWatch -JobState $jobState
        if ($orphans -and $orphans.Count -gt 0) {
            Write-Output ""
            Write-Output "[orphan-processes] count=$($orphans.Count) (alive after batch exited; NOT auto-killed)"
            foreach ($o in $orphans) {
                Write-Output "- pid=$($o.Pid) name=$($o.Name) cmd=$($o.Cmd)"
            }
        }
    }
}

exit $exitCode
