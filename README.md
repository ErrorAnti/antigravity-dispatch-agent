# antigravity-dispatch-agent

Cross-harness coding agent orchestration with native CLI delegation, persistent sessions, and quota-aware dispatch.

<p align="center">
  <img src="assets/mascot.jpg" alt="AI Mascot inspired by Bilibili @ZipZipPipe" width="360" />
  <br />
  <sub>配图由 GPT Image 生成；角色形象原型来自 B 站 <b>ZipZipPipe（zipzipzip）</b>设计的 AI 拟人化形象</sub>
  <br />
  <sub><i>Generated with GPT Image; character design based on the AI personification series by <b>ZipZipPipe</b> on Bilibili.</i></sub>
</p>

A Windows multi-agent CLI dispatcher and orchestrator **built specifically for Antigravity** (supporting **OpenCode**, **Codex**, and **Antigravity (`agy`)** workers).

> **Note**: This tool is tailored for Antigravity as the leader/host agent. While it can run under other host agents (e.g., Codex CLI), full compatibility and ergonomics outside Antigravity are not guaranteed.

Designed for Leader-Worker multi-agent workflows: it encapsulates CLI quirks, prevents Windows UTF-8 encoding corruption, protects the leader agent's context window via budgeted inline output, and provides non-destructive observability (`runs`, `pulse`, `ask`, `check`, `quota`, `cancel`).

## Features

- **Unified Interface**: Dispatch single tasks (`dispatch-agent.ps1`) or concurrent manifest batches (`dispatch-batch.ps1`) across OpenCode, Codex, and Antigravity CLI.
- **Context Protection (`inline.mjs`)**: Emits a single-line metadata header (`inline=full|summary|truncated|none|empty`, `verdict=PASS|FAIL|BLOCKED`, `sandbox=`, `readPolicy=`) with `<!-- summary -->` extraction and elastic batch budgets, while silently writing full execution traces to `trace=`.
- **Windows UTF-8 Hardened**: Eliminates PowerShell/Node/Python encoding garbling via UTF-8 stdin piping and environment hardening (see [docs/WINDOWS-UTF8.md](docs/WINDOWS-UTF8.md)).
- **Safe Observability & Control**:
  - `runs` / `pulse` / `ask` / `check`: Read-only mid-flight status queries with `estRem` time estimates without interrupting running workers.
  - `stats` (`stats.mjs`): Historical duration bucketing (`p50` / `p80` and confidence) by `(engine, model, effort, mode)` for accurate wave planning.
  - `wait`: Event-driven batch wave waiting with `-AfterDone` cursor, `-AlphaSec` area-based wakeup, and `-Any` early wakeups.
  - `job-watch.ps1`: Win32 Nested Job Object orphan process detection (reports survivors without force-killing).
  - `quota`: Unified quota inspection across supported engines.

## Design Highlights

Different multi-agent orchestrators optimize for different workflows (e.g., MCP servers, tmux-based POSIX setups, or cross-platform web dashboards). `antigravity-dispatch-agent` is specifically designed around **Antigravity on Windows**, focusing on:

- **Zero-Overhead Native CLI Delegation**: Built directly for Antigravity's native CLI workflow without requiring an extra MCP server or background daemon.
- **Windows-First UTF-8 Hardening**: Uses UTF-8 stdin piping, `PYTHONUTF8`, and PowerShell encoding guards so non-ASCII prompts and outputs stay clean across Windows consoles.
- **Leader Context Protection**: Returns a compact single-line metadata summary, automatic `<!-- summary -->` extraction, and budgeted inline output (`inline=full|summary|truncated|none|empty`), while archiving full execution logs to `trace=`.
- **Non-Destructive Process Safety**: Uses a Win32 Nested Job Object (`job-watch.ps1`) to detect and report surviving child processes without blindly force-killing them.
- **Persistent Sessions, Wave Waiting & Read-Only Inspection**: Supports session continuation (`-ContinueFrom` / `-SessionId`), non-intrusive mid-flight `ask`/`check` queries, `stats` bucketing, event-driven `wait`, and unified `quota` visibility.
- **Manifest-Driven Concurrency & Sandbox Control**: Coordinates parallel worker batches via `dispatch-batch.ps1` with upfront preflight validation, configurable via `DISPATCH_CODEX_READ_POLICY` (`strict`/`advisory`) and `DISPATCH_CODEX_WINDOWS_SANDBOX` (`unelevated`/`elevated`/`default`).

### Area-Based Wave Waiting Algorithm (`wait` + `stats`)

Waiting for parallel AI workers involves a classic trade-off: waking the leader agent on every single completion causes excessive context churn, while waiting for the entire batch (`all_done`) lets one slow straggler block downstream work.

`antigravity-dispatch-agent` solves this with an **event-driven Area-Based Wave Waiting algorithm** (`dispatch-ctl.ps1 -Action wait`):

- **Task-Second Area Accumulation**: Each unconsumed completed task $r$ accumulates waiting area at 1 task-second per second since its completion: $\text{area} = \sum (t_{\text{now}} - t_{\text{end}, r})$.
- **Adaptive Batching**: When $\text{area} \ge \alpha$ (`-AlphaSec`, default `300` task-seconds), the waiter wakes the leader with `nextAfterDone` cursor advancement. If 1 task finishes, it waits up to 300s for peers to join; if 5 tasks finish together, they accumulate area 5× faster and wake together in ~60s.
- **Priority Early Wakeups**: Health anomalies (`health`), batch completion (`all_done`), or `-Any` ($\alpha = 0$) bypass the area threshold and wake immediately.
- **Zero-Polling & Duration Estimation**: Uses filesystem watchers + exact timer scheduling (zero polling) paired with `stats.mjs` historical `(engine, model, effort, mode)` `p50`/`p80` buckets to report live `estRem` estimates.

## Prerequisites

- **OS**: Windows 10/11
- **PowerShell**: PowerShell 7+ (`pwsh`)
- **Node.js**: Node.js 18+ (for `.mjs` core modules)
- **At least one supported agent CLI** installed and authenticated:
  - OpenCode CLI
  - Codex CLI
  - Antigravity CLI (`agy`)

## Installation

Clone the repository and run the installer:

```powershell
git clone https://github.com/ErrorAnti/antigravity-dispatch-agent.git
cd antigravity-dispatch-agent
pwsh -NoProfile -File .\install.ps1 -Force
```

This copies the PowerShell entrypoints to `%USERPROFILE%\.local\bin` and the core modules to `%USERPROFILE%\.local\lib\dispatch-agent`.

## Quick Start

### 1. Dispatch a single task

```powershell
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-agent.ps1" `
  -Engine codex -Model gpt-6.3-astra -Effort low -Mode read `
  -RunId "audit-1" -Cwd "D:\path\to\repo" `
  -PromptFile ".\task.md" -OutFile ".\out.md"
```

### 2. Dispatch a batch manifest

Edit `examples/manifest.example.json` to point `cwd` and `promptFile` to your actual project and task files, then run:

```powershell
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-batch.ps1" `
  -Manifest ".\examples\manifest.example.json"
```

### 3. Monitor, Stats & Wave Control

```powershell
# List running tasks
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action runs -RunningOnly

# Read-only mid-flight check
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action ask -RunId "audit-1" -Question "Current progress?"

# View historical duration stats (p50/p80) across engines
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action stats -All

# Event-driven batch wait (area-based wakeup)
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action wait -Group "example-phase1" -AfterDone 0 -AlphaSec 300

# Check quota
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action quota
```

## Documentation

- [Architecture & Engine Adapter Guide](docs/ARCHITECTURE.md)
- [Windows UTF-8 Hardening Notes](docs/WINDOWS-UTF8.md)

## License

[MIT](LICENSE)
