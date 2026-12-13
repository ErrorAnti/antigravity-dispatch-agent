# Windows 中文乱码与 PowerShell 7 迁移排坑记录（2026-12-01）

> 适用范围：Windows 简体中文系统（`ACP=936` / `OEMCP=936`）下，Antigravity 2.0 主代理 + Codex CLI + OpenCode CLI 协作时的中文乱码治理方案。
> 设计底线：**不修改 Windows 系统全局 Beta UTF-8**（避免影响老旧桌面软件/压缩包且无需重启），全部采用用户级、可逆的最小配置。

---

## 1. 三个不同来源的乱码根因

| 端 | 现象 | 真正根因 |
| --- | --- | --- |
| **Antigravity 2.0 (`run_command`)** | 手动跑 `Get-Content` 读无 BOM UTF-8 中文文件输出“錕斤拷” | Antigravity 2.0 在 Windows 下默认硬走 **Windows PowerShell 5.1**，其 `Get-Content` 不带 `-Encoding UTF8` 时默认按 GBK (CP936) 解码 |
| **Codex CLI (`read-only` 沙盒 & 常规)** | 子 shell 输出 `# SampleProject Ŀ`（U+FFFD），甚至触发 GPT-6.2 Sol 反复 Base64 / 码点解码白烧数千 token | ① 子进程 `pwsh` 无 UTF-8 Profile 时管道继承系统 CP936，而 Codex（Rust）按 UTF-8 读取；② 原装 Microsoft Store 版 `pwsh.exe` 位于用户私有 `WindowsApps` 目录，Codex `read-only` 隔离账户 `CodexSandboxOffline` 无权访问，被迫降级成 PS 5.1 + `ConstrainedLanguage`（无法调用 `[Console]::OutputEncoding`） |
| **OpenCode CLI (`shell` 工具)** | 内置 `read` 工具正常，但调 `shell` 工具运行 `pwsh` 读中文输出 `# SampleProject Ŀ` | OpenCode 默认以 **`pwsh -NoProfile`** 拉起 shell，跳过了用户的 `PowerShell\profile.ps1`，控制台输出回退到系统 CP936 (GBK) |

---

## 2. 落地治理方案（6 项固化）

### 2.1 将 PowerShell 7 从 Microsoft Store 迁至机器级 MSI
- **动作**：先用 `winget install --id Microsoft.PowerShell --exact --source winget --installer-type wix --scope machine` 安装到 `C:\Program Files\PowerShell\7\pwsh.exe`（当前版本 `7.6.10`），验证后再 `Remove-AppxPackage` 卸载商店版（原 `Microsoft.PowerShell_7.7.0.0_x64__8wekyb3d8bbwe`），重启客户端刷新机器级 `PATH`。
- **效果**：`C:\Program Files\PowerShell\7\pwsh.exe` 对全机账户（含 `CodexSandboxOffline` 沙盒）可读可执行，Codex `read-only` 沙盒不再降级成 PS 5.1。

### 2.2 五处用户级 UTF-8 配置文件

| # | 文件路径 | 作用 | 覆盖场景 |
| --- | --- | --- | --- |
| 1 | `%USERPROFILE%\Documents\PowerShell\profile.ps1` | 将 `$OutputEncoding`、`[Console]::OutputEncoding/InputEncoding` 设为无 BOM UTF-8（`ConstrainedLanguage` 下回退 `chcp.com 65001`） | Codex `danger-full-access` 及常规 PowerShell 7 会话 |
| 2 | `%USERPROFILE%\Documents\WindowsPowerShell\profile.ps1` | 设置 `$PSDefaultParameterValues['*:Encoding'] = 'utf8'` 及控制台无 BOM UTF-8 | Antigravity 2.0 默认 PowerShell 5.1 壳（裸 `Get-Content` 零乱码） |
| 3 | `%USERPROFILE%\.codex\config.toml` | `[shell_environment_policy.set]` 追加 `PYTHONUTF8 = "1"`、`PYTHONIOENCODING = "utf-8"` | Codex 子进程内所有 Python 脚本 |
| 4 | `%USERPROFILE%\.codex\AGENTS.md` | 指示 Codex 在 Windows `read-only` / `workspace-write` 沙盒（读不到用户 profile 且受限语言）下改用 `node -e` / `python -c` 读写中文 | Codex `read-only` 沙盒 |
| 5 | `%USERPROFILE%\.config\opencode\AGENTS.md` + `engines/opencode.mjs` | 指示 OpenCode 优先用内置 `read` 工具；用 `pwsh -NoProfile` 输出中文前加 `[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false);`；适配器同时注入 `PYTHONUTF8=1`、`PYTHONIOENCODING=utf-8` | OpenCode `shell` 工具与子进程 Python |

---

## 3. 已知微小边界与回滚方式

1. **PowerShell 5.1 的 BOM 边界**：`WindowsPowerShell\profile.ps1` 中的 `$PSDefaultParameterValues['*:Encoding'] = 'utf8'` 会让 PS 5.1 的 `Set-Content` / `Out-File` 写出带 **UTF-8 BOM** 的文件（`Get-Content` 读写无影响）。日常写代码统一走 `write_file` / Node / Python，不受影响；如某次需要禁用，删除或注释该文件即可。
2. **老旧 GBK 命令行工具**：若极少数远古 `.bat` 工具强制期望 GBK 管道，可在调用时使用 `pwsh -NoProfile` 绕过用户 Profile。
3. **快速复测命令**（换机或升级 CLI 后可复跑）：
   - PS 5.1：`powershell.exe -Command "Get-Content -LiteralPath 'sample-guide.md' -TotalCount 3"`
   - PS 7：`pwsh -Command "Get-Content -LiteralPath 'sample-guide.md' -TotalCount 3"`
   - 双引擎：通过 `dispatch-agent.ps1` 分别派发 Codex (`read`) 与 OpenCode (`read`) 执行一次读中文文件命令，确认 stdout 无 ``（U+FFFD）且无重试。
