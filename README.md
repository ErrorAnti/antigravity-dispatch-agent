# antigravity-dispatch-agent

Cross-harness coding agent orchestration with native CLI delegation, persistent sessions, and quota-aware dispatch.

A Windows multi-agent CLI dispatcher and orchestrator **built specifically for Antigravity** (supporting **OpenCode**, **Codex**, and **Antigravity (`agy`)** workers).

> **Note**: This tool is tailored for Antigravity as the leader/host agent. While it can run under other host agents (e.g., Codex CLI), full compatibility and ergonomics outside Antigravity are not guaranteed.

Designed for Leader-Worker multi-agent workflows: it encapsulates CLI quirks, prevents Windows UTF-8 encoding corruption, protects the leader agent's context window via budgeted inline output, and provides non-destructive observability (`runs`, `pulse`, `ask`, `check`, `quota`, `cancel`).

## Features

- **Unified Interface**: Dispatch single tasks (`dispatch-agent.ps1`) or concurrent manifest batches (`dispatch-batch.ps1`) across OpenCode, Codex, and Antigravity CLI.
- **Context Protection**: Emits a single-line metadata header + budgeted inline output (`inline=full|truncated|none`), while silently writing full execution traces to `trace=`.
- **Windows UTF-8 Hardened**: Eliminates PowerShell/Node/Python encoding garbling via UTF-8 stdin piping and environment hardening (see [docs/WINDOWS-UTF8.md](docs/WINDOWS-UTF8.md)).
- **Safe Observability & Control**:
  - `ask` / `check`: Read-only mid-flight status queries without interrupting running workers.
  - `job-watch.ps1`: Win32 Nested Job Object orphan process detection (reports survivors without force-killing).
  - `quota`: Unified quota inspection across supported engines.

## Why `antigravity-dispatch-agent`?

Most open-source multi-agent CLI wrappers on GitHub are either **generic cross-agent MCP/sidecar prototypes** or **POSIX/tmux-first orchestrators**. `antigravity-dispatch-agent` is built specifically around real-world pain points when using **Antigravity on Windows**:

| Aspect | Typical Community Wrappers | `antigravity-dispatch-agent` |
|---|---|---|
| **Host Focus** | Generic / Claude-first / MCP-based | **Antigravity-native CLI workflow** (zero MCP server overhead) |
| **Windows & Encoding** | Often assumes Linux/macOS/tmux; prone to PowerShell CP936/UTF-8 garbling | **UTF-8 hardened** (UTF-8 stdin piping + `PYTHONUTF8` + PS encoding guards) |
| **Context Protection** | Dumps full raw stdout/stderr back to the main agent | **Budgeted inline output** (`inline=full\|truncated\|none`) + silent `trace=` logs |
| **Orphan Processes** | Fire-and-forget or blind `taskkill` | **Win32 Nested Job Object** (`job-watch.ps1`) — detects and reports survivors without force-killing |
| **Mid-flight Inspection** | Wait blindly or tail raw logs | **Read-only `ask` / `check`** queries & unified **`quota`** inspection |
| **Batch Orchestration** | Sequential scripts or basic loops | **Manifest-driven concurrency** (`dispatch-batch.ps1`) with preflight checks |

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

### 3. Monitor & Control

```powershell
# List running tasks
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action runs -RunningOnly

# Read-only mid-flight check
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action ask -RunId "audit-1" -Question "Current progress?"

# Check quota
pwsh -NoProfile -File "$env:USERPROFILE\.local\bin\dispatch-ctl.ps1" -Action quota
```

## Documentation

- [Architecture & Engine Adapter Guide](docs/ARCHITECTURE.md)
- [Windows UTF-8 Hardening Notes](docs/WINDOWS-UTF8.md)

## License

[MIT](LICENSE)
