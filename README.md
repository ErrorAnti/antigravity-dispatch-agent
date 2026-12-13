# dispatch-agent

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

Most existing multi-agent CLI wrappers or Antigravity sidecars focus only on spawning child processes or rely on heavy MCP/CDP bridges. `antigravity-dispatch-agent` is engineered specifically for **Antigravity on Windows** production workflows:

| Capability | Typical Wrappers / Prototypes | `antigravity-dispatch-agent` |
|---|---|---|
| **Host Integration** | Generic or requires extra MCP server setup | Zero-MCP, native `run_command` + PowerShell/Node ESM |
| **Context Protection** | Dumps raw stdout/stderr into leader context | Single-line metadata + budgeted `inline` output + silent `trace=` |
| **Windows UTF-8** | Frequently garbles CJK/UTF-8 across PS/Python | Hardened UTF-8 stdin piping & env injection |
| **Orphan Processes** | Ignores leaked processes or blindly `taskkill`s | Win32 Nested Job Object tracking (reports without force-killing) |
| **Mid-flight Inspection** | Blind wait or polling logs | Read-only `ask` / `check` queries + unified `quota` |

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
