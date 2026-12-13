# dispatch-agent — 本机多 Harness 统一派发框架

> 文档定位：本机异构子代理调度工具（`~/.local/bin/dispatch-agent.ps1` + `~/.local/lib/dispatch-agent/`）的架构、协议与维护手册。
> 阅读时机：**仅在修改/扩展本工具、接入新 harness 引擎或排查调度器自身故障时读取**；日常调用子代理只需看全局 `~/.gemini/config/AGENTS.md` §3。

---

## 1. 设计原则

1. **过程隔离，只交回最终答复**：所有中间工具调用、终端进度、思考与过程报错静默落盘至 `*.trace.log` / `*.trace.jsonl`，绝不污染主代理上下文。
2. **零轮询、零常驻守护进程**：依赖 Antigravity 宿主原生的 `run_command(WaitMsBeforeAsync=500)` + `<SYSTEM_MESSAGE>` 响应式唤醒；每个子任务对应一个短命单任务监督进程（任务退出即退出）。
3. **只报告不越权**：退出时通过 Windows 内核 Nested Job Object 侦测存活后代进程，**不设 `KILL_ON_JOB_CLOSE`**，只列出 `pid / name / cmd` 交由主代理决策。
4. **原样透传 + 结构化归因**：元数据行标注 `errorKind=` 供机器决策；上游已有明确报错文本时直接透传 `[error-tail]`，不加冗余中文翻译。
5. **即插即用扩展**：新增 harness 只需在 `engines/` 目录放一个 `<name>.mjs`，入口脚本与公共调度器零修改。

### 1.1 波次分组哲学与刻意不做的边界（Anti-Goals，后续维护必守）

> 本工具只提供两块极简原子积木：**单发（`dispatch-agent`）** 与 **按波次聚合收网（`dispatch-batch`）**；复杂的动态决策永远留在主代理大脑里，**禁止**把本工具演化成重量级编排器。

1. **`Group` 是临时“收网波次（Wave）”，不是任务的永久户口**：
   - 主代理每一轮根据当前依赖自由拼组（同组可混搭任意引擎）：
     - 只需返工 **1 个任务** → 直接回退单发 `dispatch-agent.ps1`（零 JSON 样板）；
     - 需同时返工 **≥2 个任务**（各自带不同意见/不同引擎）→ 拼一个新组用 `dispatch-batch.ps1` 一次性收网；
     - 需把上轮 A 组的某个任务挪到下一波合并跑 → 直接把 `continueFrom: "<旧RunId>"` 放进新组的 manifest 即可（`continueFrom` 按 `runId` 跨组生效，不绑定原 `group`）。
2. **刻意不支持向运行中的 Group 动态插队追加任务**：
   - 运行中组的成员集合在原子预留时即冻结，确保组结束时机与汇总结果确定可预测。若某组已在后台跑，新返工任务应单发或与下一批新任务另组新波次。
3. **刻意不内建 DAG 依赖图、自动重试状态机或常驻调度守护进程**：
   - 审核通过/部分返工/跨模型熔断升级/降级合并等分支高度依赖语义判断，属于主代理决策职责；调度层只保证原子预留、隔离执行、准确汇报与可随时只读巡检（`check`）。
   - 唯一例外是与引擎无关的**传输层网络错误自动重试**（仅 `network_error`，默认只有 `opencode` 开启 50 次，见 §4.4）：它只做「同 Session 续跑 + 指数退避 + 取消可中断」，不做任何语义级重试决策。
4. **超时不强杀，依赖宿主原生完成唤醒**：
   - 默认 `TimeoutSec=0` / `IdleTimeoutSec=0`，不设强杀型 `GroupTimeoutSec`；靠宿主 `NotificationTimeoutSeconds` 触发提醒 → `dispatch-ctl check -Group` 只读诊断 → 正常则直接挂起等待原生完成回调，绝不提前退出丢掉宿主回调。
5. **不可动摇的并发不变量（Windows）**：
   - 注册表锁依赖 Windows 内核句柄保护的目录锁（`.registry.lockdir` + 固定 `held` `'wx'` + 原子 `renameSync` 释放/回收）；
   - 每个任务拥有独立 `dispatch.mjs --worker` 进程与 `supervisorPid`，任何单任务取消绝不可回退杀 `batchPid`；
   - worker 认领预约前必须在锁外 fail-closed 校验协调器 `batchCreationTime`，并在锁内原子检查 `batchInstanceId` 与组冻结标记；
   - 任何进程终止失败必须置 `terminationFailed=true` 并保持路径与 Session 保护，直到进程真正退出。

---

## 2. 文件布局

```text
%USERPROFILE%\.local\
├── bin\
│   ├── dispatch-agent.ps1          # 极薄单任务入口：UTF-8 编码初始化、挂接 Job Object、转发参数给 dispatch.mjs、退出时输出孤儿列表
│   ├── dispatch-batch.ps1          # 极薄批量入口：挂接组级 Job Object、转发 manifest 给 batch.mjs、退出时输出孤儿列表
│   ├── dispatch-ctl.ps1            # 极薄控制入口：runs / pulse / ask / cancel / quota / check / stats / wait（转发给 ctl.mjs）
│   └── codex.cmd                   # 动态 shim：按 mtime 自动定位最新 %LOCALAPPDATA%\OpenAI\Codex\bin\*\codex.exe
└── lib\dispatch-agent\
    ├── README.md                   # 本文档
    ├── WINDOWS-UTF8.md             # Windows 中文乱码三端根因、5 处固化配置与 PowerShell 7 MSI 迁移记录
    ├── job-watch.ps1               # Win32 Nested Job Object P/Invoke（C# Add-Type 调 kernel32.dll，零轮询/零磁盘写）
    ├── runs.mjs                    # 运行态注册表（runs/<scope>/<runId>.json 与 _groups/<groupId>.json 原子读写、进程存活性与防 PID 复用、UTF-8 安全 trace 尾部）
    ├── inline.mjs                  # 纯函数：Summary-first 摘要提取、VERDICT 枚举提取、UTF-16 安全首尾裁剪与有界错误尾
    ├── dispatch.mjs                # 公共调度器：参数解析、原子注册与 sessionId 实时回填、spawnToFiles、classifyError、网络错误重试、worker IPC 模式
    ├── batch.mjs                   # 批量调度器：manifest 严格预检、原子预留、受限/无限并发 fork、组级最终化、去重 quota
    ├── ctl.mjs                     # 控制器，含组级只读进度问答、耗时统计与事件驱动等待
    ├── stats.mjs                   # 纯函数，按引擎、模型、effort 和模式统计耗时
    ├── runs\                       # 本地运行态记录（按 ANTIGRAVITY_CONVERSATION_ID / -Scope 分桶，全局保留最近 200 条已终结记录，每个 scope 最近 20 条优先保留，必要时可超出总额）
    └── engines\
        ├── agy.mjs                 # Antigravity CLI 适配器（run / extractSessionId / ask / getQuota：`agy usage`）
        ├── codex.mjs               # Codex 适配器（run / extractSessionId / ask / getQuota：本地 rollout rate_limits）
        └── opencode.mjs            # OpenCode 适配器（run / extractSessionId / ask / getQuota：OpenCode Go 实时用量接口）
```

### 配套 Windows 中文 UTF-8 固化（独立于本目录，修改编码问题时一并核对）
- `%USERPROFILE%\Documents\PowerShell\profile.ps1`：PowerShell 7 全局 `$OutputEncoding` 与 `[Console]::OutputEncoding/InputEncoding` 设为 UTF-8（无 BOM），覆盖 Codex `danger-full-access` 及常规 `pwsh`。
- `%USERPROFILE%\Documents\WindowsPowerShell\profile.ps1`：Windows PowerShell 5.1 默认 `$PSDefaultParameterValues['*:Encoding'] = 'utf8'` 与 UTF-8 控制台编码，覆盖 Antigravity `run_command` 默认 PS 5.1 壳。
- `%USERPROFILE%\.codex\config.toml`：`[shell_environment_policy.set]` 注入 `PYTHONUTF8 = "1"`、`PYTHONIOENCODING = "utf-8"`。
- `%USERPROFILE%\.codex\AGENTS.md`：告知 Codex 在 Windows `read-only` / `workspace-write` 沙盒（`CodexSandboxOffline` 隔离账户 + 降级 PS 5.1 + `ConstrainedLanguage` + CP936）下改用 `node -e` / `python -c` 读写中文。
- `%USERPROFILE%\.config\opencode\AGENTS.md`：告知 OpenCode 在 `pwsh -NoProfile` shell 命令输出中文前加 `[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false);`（且 `engines/opencode.mjs` 同步注入 `PYTHONUTF8=1`）。

---

## 3. 执行链路

```text
Antigravity run_command (WaitMsBeforeAsync=500)
  └─► dispatch-agent.ps1
        ├─ 1. Start-BkJobWatch (CreateJobObjectW + AssignProcessToJobObject 挂入自身，0 竞态)
        ├─ 2. & node dispatch.mjs ...
        │       ├─ 校验参数 / PromptFile / Cwd / engines/<engine>.mjs（失败 <50ms 同步 exit 2）
        │       ├─ 追加 [Delivery Note] 反漏报提示（可用 -NoGuidance 关闭）
        │       ├─ 调用 engine.run(ctx) → spawnToFiles（stdout/stderr 全落盘 traceFile）
        │       │    ├─ TotalTimer (-TimeoutSec, 默认 0 = 关闭) → taskkill /T /F
        │       │    └─ IdleWatchdog (-IdleTimeoutSec, 默认 0 = 关闭, fstat 监测字节增长) → stalled
        │       ├─ classifyError() 产出 errorKind
        │       └─ 输出 1 行 [dispatch] 元数据 + 最终正文（>2000 字符或 >40 行自动折叠，优先显示摘要）
        └─ 3. finally: Complete-BkJobWatch → QueryInformationJobObject(JobObjectBasicProcessIdList)
                ├─ 排除自身 $PID，反查 Win32_Process 获取 Name/CommandLine
                ├─ 若有存活后代，打印 [orphan-processes] 块
                └─ CloseHandle(hJob)（不杀孤儿进程）

Antigravity run_command (WaitMsBeforeAsync=500)
  └─► dispatch-batch.ps1 -Manifest <batch.json>
        ├─ 1. Start-BkJobWatch（一个组级 Nested Job Object，所有 worker/孙进程自动继承）
        ├─ 2. & node batch.mjs ...
        │       ├─ 严格预检 manifest（任何错误 → 同步 exit 2，零 worker、零注册表文件）
        │       ├─ pruneOldRuns() 一次 → reserveRuns(所有任务, groupRecord) 原子预留
        │       ├─ 按 concurrency 并发 fork(dispatch.mjs --worker)：IPC 下发 spec，父进程只收结果
        │       │    └─ 每次启动前重读 group.cancelRequested / run.status，已取消任务绝不再 fork
        │       ├─ 全部 settle → 按引擎去重查询 quota（≤6s 独立预算）→ 更新 _groups/<groupId>.json
        │       └─ 输出组级表头 + 每任务摘要 + 有预算的正文（随未取消任务数调整）
        └─ 3. finally: Complete-BkJobWatch → [orphan-processes]（同上，只报不杀）
```

---

## 4. CLI 参数参考（`dispatch-agent.ps1`）

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `-Engine <name>` | 是 | — | 对应 `engines/<name>.mjs`（如 `opencode`、`codex`、`agy`） |
| `-PromptFile <path>` | 是 | — | UTF-8 任务书文件路径（通过 stdin 传入，无命令行长度/转义限制） |
| `-Cwd <dir>` | 否 | 当前目录 | 子代理工作目录 |
| `-Mode read\|write` | 否 | `read` | OpenCode：`write` 加 `--auto`；Codex：`read` 默认使用 `read-only`，`write`=`danger-full-access`；agy：`read` 显式传 `--settings '{"agentMode":"","toolPermission":"request-review"}'`，`write` 传 `--mode accept-edits --dangerously-skip-permissions` |
| `-Model <id>` | 否 | 引擎默认 | OpenCode 默认 `opencode-go/deepseek-v4.1-flash#max`；Codex 默认 `gpt-6.3-astra`；agy 默认 `gemini-4-hydrogen-low` |
| `-Effort <lvl>` | 否 | `low`（Codex） | 传给 Codex `model_reasoning_effort`；agy 仅在显式提供时追加 `--effort` |
| `-SessionId <id>` | 否 | — | 多轮续聊（OpenCode 传 `--session`；Codex 自动切 `exec resume`；agy 传 `--resume`） |
| `-ContinueFrom <oldRunId>` | 否 | — | 按旧任务的 `RunId` 自动解析 `sessionId` 续聊（要求旧任务已结束且同引擎；未传 `-Label` 时自动继承原命名） |
| `-RunId <id>` | 否 | 自动生成 | 显式任务 ID（`[a-zA-Z0-9._-]`，≤64 字符，禁用 Windows 保留设备名及 `.prev-<digits>`）；保留期内同一对话 scope 内不可复用（无论运行中或已结束重名均报错拒绝）；未传时自动基于 `-ContinueFrom` 或 PromptFile 基名加 6 位随机后缀生成（碰撞自动重试） |
| `-Label <text>` | 否 | 空（可选） | 可选人类可读备注；未传且无续聊继承时留空不展示（日常推荐直接用语义化 `-RunId` 替代） |
| `-OutFile <path>` | 否 | — | 最终答复落盘路径；未传且超长折叠时自动落盘到 `%TEMP%` |
| `-TraceFile <path>` | 否 | `<OutFile>.trace.<ext>` | 过程日志路径（未传 `-OutFile` 时落盘到 `%TEMP%`） |
| `-TimeoutSec <n>` | 否 | `0`（不强杀） | 每次尝试的超时秒数，重试时重新计时（默认 `0` 关闭，配合宿主 `NotificationTimeoutSeconds` 检查点使用；传正数开启硬杀） |
| `-IdleTimeoutSec <n>` | 否 | `0`（不强杀） | 零输出静默硬杀阈值秒数（默认 `0` 关闭；`pulse`/`runs` 在 ≥600s 无输出时仅标 `stale=true`） |
| `-MaxNetworkRetries <n>` | 否 | 引擎默认（`opencode`=50，`codex`/`agy`=0） | 传输层 `network_error` 自动重试次数（不含首次尝试）：`0` 关闭；`≥0` 覆盖引擎默认；省略或 `-1` 用引擎默认（见 §4.4） |
| `-Ephemeral` | 否 | 关 | Codex `--ephemeral`（**要求 Codex 开子代理时勿传**） |
| `-SkipGitCheck` | 否 | 关 | Codex `--skip-git-repo-check` |
| `-Quiet` | 否 | 关 | stdout 只输出元数据行（`inline=none`），正文仅写 `-OutFile` |
| `-NoGuidance` | 否 | 关 | 关闭自动附加的 `[Delivery Note]` 反漏报提示 |
| `-NoJobWatch` | 否 | 关 | 关闭 Win32 Nested Job Object 孤儿侦测 |

### 4.1 控制入口（`dispatch-ctl.ps1`）

| 动作 (`-Action`) | 必填标识 | 说明 |
| --- | --- | --- |
| `stats` | 无 | 按桶统计当前 scope 中成功任务的耗时，可用 `-All` 合并所有 scope |
| `wait` | `-Group <id>` | 订阅固定波次，按累计等待面积或健康事件唤醒，只展示尚未消费的终态 |
| `runs` | 无（可选 `-RunningOnly` / `-Group <id>`） | 列出活跃及近期已结束的子代理（含 `runId / status / alive / elapsed / lastOutput / label / session`）；传 `-Group` 时按 `_groups/<id>.json` 的 manifest 顺序展示组内**全部**成员（不受 20 条上限截断），表头附带 `group=<id>` |
| `pulse` | `-RunId <id>`（或 `-Engine`+`-SessionId`） | 零 LLM 成本脉搏 + 最新 8 行安全截断 trace 尾部 |
| `ask` | `-RunId <id>` + `-Question` / `-QuestionFile` | 先输出 1 行 `[ask-pulse]`，再用低价只读模型回答（OpenCode 并发 `fork` 切 `deepseek-v4.1-flash`；Codex 并发 `fork` 切 `gpt-6-luna` `low` + `read-only` + `--ephemeral`；agy 不对运行中会话 `--resume`，而是另起只读 `gemini-4-hydrogen-low`，把显式 `traceTail` 以独立 `[Live Trace Tail]` 头注入 prompt，仅据 trace 作答；无 trace 的 detached 查询直接拒绝并返回 `trace_unavailable`），附带 ≤15 行 / ≤2KB `[Live Trace Tail]` |
| `cancel` | `-RunId <id>` 或 `-Group <id>`（互斥） | 单任务：校验 `pid + CreationTime` 防 PID 复用后终止进程树；`queued/reserved` 直接标记 `cancelled`，`finishing` 短暂等待并如实报告，`terminationFailed=true` 时不谎报已终止。组级：先持久化 `cancelRequested=true` 冻结 `batch.mjs` 的后续 fork，再先把 `queued/reserved` 全部标记取消，最后逐个终止 `starting/running`（**绝不把 `batchPid` 当取消目标**） |
| `check` | `-Group <id>` 或 `-RunId <id>`（互斥） | 组级只读进度检查：默认中文问题“当前到了哪里？是否遇到了什么困难，有没有卡住？还剩下什么？简单回答。”；对活跃任务以受限并发（默认 4）执行 `ask`（默认 45s/个、总预算 `-TimeoutSec` 120s），已完成任务直接展示状态与 `out=`，排队/启动中任务只打脉搏；`-NoAsk` 完全跳过问答只用 trace 尾部。**严格只读，不修改 `runs/*.json`** |
| `quota` | 无（可选 `-Engine` / `-SessionId`；不接受 `-RunId`/`-Scope`/`-All`） | 查询引擎额度：Codex 零网络读本地 rollout `rate_limits` 快照（支持 `-SessionId`）；OpenCode 忽略 `-SessionId`，通过 `auth export` 内存取 Go key 查询 `opencode.ai/inference/go/v1/usage`（兜底 `/zen/go/v1/usage`）；agy 调用 `agy usage`（10s 预算）解析 Gemini / Claude 各自 5h & 7d 剩余额度 |

> **显式标识红线**：单任务控制必须明确指定目标。组级操作使用 `-Group`，`stats` 只聚合历史记录。

#### 耗时统计与波次等待

```powershell
dispatch-ctl.ps1 -Action stats -All
dispatch-ctl.ps1 -Action stats -Scope project-a -Engine codex -Model gpt-6.3-astra -Effort low -Mode read
dispatch-ctl.ps1 -Action wait -Group review -AfterDone 0 -AlphaSec 300 -TimeoutSec 1800
# 若上次返回 nextAfterDone=2，立即等待下一条新终态
dispatch-ctl.ps1 -Action wait -Group review -AfterDone 2 -Any
```

两者默认使用当前 scope，均可用 `-Scope` 指定范围。只读注册表，不清理历史、不调用模型、不读取输出文件。

- `stats` 的 `-All` 与 `-Scope` 互斥。四个过滤项独立精确匹配规范化字段。Codex 拆分模型末尾的已知 effort，缺省为 low。OpenCode 保留 provider 和 `#variant`，effort 为空。AGY 使用记录中的 effort。只计入模式为 read/write、耗时为有限正数、执行成功且无终止失败的样本。成功重试计入 `retried`。按最近秩计算分位数，按 p50 升序展示。少于 3 条只报 p50 并标记 insufficient，3–9 条另报 p80 并标记 low，10 条起正常显示两项。各桶独立，不补样本。
- `wait` 先监听 scope 与 `_groups` 目录，再读取组和成员。首次预约最多等 5 秒，受总超时限制。锁定成员列表和批次实例后，将终态按完成时间、runId 升序排列，跳过 `-AfterDone` 条（默认 0）。消费后将 `nextAfterDone` 传给同一波次的下一次等待。计数游标依赖完成顺序稳定，不保证乱序写入时逐条恰好消费一次。
- `-AlphaSec` 默认 300 任务秒，支持非负小数。每条未消费结果从实际完成时刻累计等待，包含订阅前的时间。两条同时完成的结果等待 150 秒就达到默认阈值。`-Any` 等价于阈值 0。目录事件触发重新计算，定时器直接指向预计达标时刻或截止时间。Windows 另监听协调器进程退出。
- 唤醒优先级为 `health`、`all_done`、`any`、`area`、`timeout`。新执行失败、终止失败或协调器异常触发 health。执行成功的 `verdict=FAIL` 仍正常合并。stale、运行中有重试记录的 retrying 和 queued 仅作提示。`-TimeoutSec` 是等待者自身的正整数秒数，默认 1800，不终止任务。ask/check 仍默认 120 秒。
- 五种正常观察结果均退出 0，监听或读取失败退出 1，参数错误、组未找到或实例不匹配退出 2。未完成波次仍由原 batch 负责收尾。
- `wait` 返回时，`[remaining]` 逐项列出运行中的 runId、已运行时间和历史耗时分位数，排队任务只计入 `[queued]`。`check` 在运行行末显示同一估时提示。两者只读跨 scope 的统计数据，按 engine、model、effort、mode 分桶，不影响唤醒时机或退出码。
- 例如历史 p50 为 60 秒、p80 为 120 秒，已运行 10 秒时显示 `estRem=50s..110s`，运行 90 秒时显示 `estRem<=30s(to p80)`，运行 150 秒时显示 `overP80(+30s)`。这些时间是距历史分位点的差值，不能保证任务在此期间完成。有效样本少于 3 条或缺少开始时间时显示 `estRem=unknown(n=样本数)`。

---

### 4.2 批量入口（`dispatch-batch.ps1` + `batch.mjs`）

| 参数 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `-Manifest <path>` | 是 | — | UTF-8 JSON 清单路径（自动剥离可选 BOM）；清单内相对路径全部相对**清单所在目录**解析 |
| `-Group <id>` | 否 | 清单值 / 自动生成 | 组 ID（`[a-zA-Z0-9._-]` ≤64）；与 `manifest.group` 同时提供且不一致时直接拒绝；都未提供时自动生成 `grp-<hhmm>-<6hex>` |
| `-Scope <name>` | 否 | 宿主环境 scope | 运行态分桶（与单任务一致） |
| `-Concurrency <n>` | 否 | 清单值 / `0` | `≥0` 时覆盖清单并发；`0` = 不限并发一次全部启动；`-1` = 使用清单值 |
| `-Quiet` | 否 | 关 | 只输出组表头 + 每任务摘要，不输出正文块 |
| `-NoJobWatch` | 否 | 关 | 关闭组级 Win32 Nested Job Object 孤儿侦测 |

**Manifest 结构**（顶层只允许 `version / group / concurrency / defaults / tasks`，未知键视为拼写错误直接拒绝）：

```json
{
  "version": 1,
  "group": "impl-phase2",
  "concurrency": 4,
  "defaults": {
    "engine": "opencode",
    "model": "opencode-go/deepseek-v4.1-flash#max",
    "mode": "write",
    "cwd": "C:/proj",
    "timeoutSec": 0,
    "idleTimeoutSec": 0,
    "maxNetworkRetries": 50
  },
  "tasks": [
    { "runId": "impl-a", "promptFile": "tasks/a.md", "outFile": "out/a.md" },
    { "runId": "impl-b", "promptFile": "tasks/b.md", "outFile": "out/b.md", "label": "b" },
    { "runId": "audit-a", "engine": "codex", "model": "gpt-6.3-astra", "effort": "low", "mode": "read",
      "promptFile": "tasks/audit.md", "outFile": "out/audit.md" }
  ]
}
```

- **公共键**：`engine / model / effort / mode / cwd / ephemeral / skipGitCheck / timeoutSec / idleTimeoutSec / maxNetworkRetries / noGuidance / label`；**仅任务键**：`runId / promptFile / outFile / traceFile / sessionId / continueFrom`（放进 `defaults` 会被拒绝）。
- **异构引擎合并**：任务显式声明了与 `defaults.engine` **不同**的 `engine` 时，自动清空继承的 `defaults.model / effort / ephemeral / skipGitCheck / maxNetworkRetries`（除非任务本身显式设置）；`cwd / mode / timeoutSec / idleTimeoutSec / noGuidance` 仍照常继承。这样切到 `codex` / `agy` 的任务不会误继承 `opencode` 的 50 次网络重试，而是回到该引擎自己的默认值（`0`）。合并用 `hasOwnProperty` 判定，显式 `false` / `0` / `""` 不会被 `||` 吞掉。
- **网络重试**：`maxNetworkRetries` 必须是 `≥0` 的整数（`0` = 关闭）；省略时按目标引擎默认值（`opencode`=50，`codex`/`agy`=0）。机制见 §4.4。
- **预检与原子性**：`cwd` 必须存在且为目录、`promptFile` 必须存在且可读、每个引擎 `engines/<name>.mjs` 必须存在（每个引擎模块只加载一次）；`mode` 仅 `read|write`；`timeoutSec/idleTimeoutSec` 为 `0..2147483` 的有限数字；`continueFrom` 必须已终结、同引擎、有 `sessionId`，不能与显式 `sessionId` 冲突、不能被同批两个任务复用、不能指向仍被活跃任务占用的会话。任何错误（含路径冲突、RunId/Group 已存在、批内 `x.md` 与 `x.txt` 派生出同一 trace、`outFile === traceFile`）都在 **fork 任何 worker 之前** 以 `exit 2` 失败，`reserveRuns` 失败会回滚本批已创建的全部注册表文件。
- **自动分配**：省略 `outFile` 时分配到 `%TEMP%\dispatch-batch-<group>-<runId>-<rand>.out.md`；省略 `traceFile` 时按引擎 `traceExt` 从 `outFile` 派生；`stderrFile` 由引擎 `deriveStderrPath(traceFile)` 计算；省略 `runId` 时用 `generateRunId(engine, hint)` 生成并在碰撞时重试。
- **默认不强杀**：`timeoutSec` / `idleTimeoutSec` 默认 `0`，批次不会强制整组超时；需要硬杀时在 `defaults` 或具体任务上显式给正数。
- **组级 Job Object**：`dispatch-batch.ps1` 只挂载一个组级 Nested Job Object，所有 worker 与孙进程自动继承；退出时 `Complete-BkJobWatch` 只列出 `[orphan-processes]`，**不自动强杀**。

**退出码**

| 退出码 | 含义 |
| --- | --- |
| `0` | 全部成功（`failed=0 && cancelled=0`） |
| `1` | 至少一个任务失败（`failed>0`） |
| `2` | manifest / 预检 / 原子预留错误（零 worker 启动） |
| `130` | 无失败但有任务被取消（`failed=0 && cancelled>0`） |

**批量正文预算**按未取消任务数 `n` 计算。字符上限为 `min(12000, max(4000, 1600 × n))`，行数上限为 `min(240, max(80, 32 × n))`。每块按剩余预算和剩余任务数分配，未用额度留给后续任务。先显示失败任务的错误尾部（每块最多 1200 字符、20 行），再依次显示短答、显式摘要和首尾片段。块标题、截断说明及分隔换行均计入预算。相邻块之间的换行只占一个字符。预算不足时省略正文块，保留任务元数据。

### 4.3 Suspend After Dispatch（零轮询等待，推荐工作流）

1. 先用 `dispatch-agent.ps1` / `dispatch-batch.ps1` 把所有互斥任务一次性派发出去。
2. **若没有独立的本地工作，立即停止调用工具并结束本轮**（suspend），等待宿主在子代理完成时自动唤醒；不要轮询 `runs`。
3. 若收到 `still running` 提醒：对批量任务执行 `dispatch-ctl.ps1 -Action check -Group <id>`（单任务用 `-RunId`）。若输出显示进度正常、没有卡死迹象，**再次直接 suspend**，继续等待自动完成唤醒，不要反复检查。
4. 只有确认卡死（例如 `stale=true` 且 ask 显示无进展）才 `dispatch-ctl.ps1 -Action cancel -Group <id>` / `-RunId <id>`；`batch-note` 明确提示运行中的任务未被杀死。

### 4.4 网络错误自动重试与 Session 续跑

- **触发范围**：仅 `classifyError()` 归因为 `network_error`（`ECONNRESET` / `ETIMEDOUT` / `ENOTFOUND` / `fetch failed` / `socket hang up` / TLS 证书等）且**未取消**、**未 `terminationFailed`** 时才重试。已有非空最终回答且 `stopReason` 为空或 `stop` 时不重试。`quota_exhausted` / `auth_failed` / `policy_refusal` / `model_unavailable` / `timeout` / `stalled` / `empty_output` / `process_crash` / `cancelled` 一律不重试。
- **默认与覆盖**：`opencode` 默认 `50` 次；`codex` / `agy` 默认 `0`（行为完全不变）。单任务用 `-MaxNetworkRetries <n>`，清单用 `defaults.maxNetworkRetries` 或任务级 `maxNetworkRetries` 覆盖；`0` = 关闭，`-1` / 省略 = 引擎默认。
- **退避**：`min(30000, 2000 × 2^attempt)` → 2s / 4s / 8s / 16s / 30s / 30s…。50 次退避合计 23 分 30 秒，另加各次执行时间。`-TimeoutSec` 对每次尝试单独计时。退避前先刷新注册表 `lastActivityAtMs`，`pulse` / `check` 不会把正常重试误判为 `stale`；每次重试前及退避期间每 `500ms` 检查任务和所属组，遇到 `cancel_requested` / `cancelled` 或组级 `cancelRequested=true` 立即中止，绝不再发起下一次尝试。
- **Session 续跑（不重做已完成写入）**：首次尝试若已产生 `sessionId`（引擎回传或 trace 实时提取），后续重试复用同一 `sessionId`，并把提示词替换为 `Network connection was interrupted. Continue from where you left off without redoing already completed work.`（默认仍附 `[Delivery Note]`，`-NoGuidance` 时不附）；若首次尝试在产生任何事件前就失败（`sessionId` 仍为空），则用原始提示词重跑。
- **trace 与元数据**：`traceFile` 始终指向最新一次尝试（`spawnToFiles` 以 `'w'` 重开），JSONL 解析与 `[error-tail]` 不会被旧尝试污染；`duration=` 包含所有尝试及退避时间，`retries=<n>` 仅在发生重试时输出（见 §5.1），注册表同步记录 `networkRetries`。

---

### Codex 只读策略

- `DISPATCH_CODEX_READ_POLICY` 未设置或为空时使用 `strict`。新建、恢复、继续会话及网络重试均使用系统级 `read-only` 沙盒。遇到 Windows 错误 740 不会自动提权。
- 显式设置 `advisory` 会让读任务使用 `danger-full-access`，仅靠每次输入中的 `[Read-Only Mode Guard]` 提示约束行为，无法阻止写入。`-NoGuidance` 不会移除此提示。写任务始终使用完全访问权限，记录中 `readPolicy` 为空字符串。
- `DISPATCH_CODEX_WINDOWS_SANDBOX` 在 Windows 上默认使用 `unelevated`，可指定 `elevated` 或用 `default` 交由 Codex CLI 决定。仅严格只读任务和 `ask` 传递此配置。`ask` 始终只读、禁用 shell 并使用临时会话。
- 两个变量的非法值都会在启动 Codex 前报错。单任务和批任务的终态记录包含 `sandbox` 和 `readPolicy`，输出行显示沙盒及显式启用的 `advisory` 策略。

## 5. 输出协议

### 5.1 元数据首行
```text
[dispatch] run=<id> | [label="<text>" |] engine=<e> | model=<m> | [verdict=<V> |] status=<s> | [errorKind=<k> |] exit=<c> | duration=<t>s | [retries=<n> |] inline=full|summary|truncated|none|empty | [session=<id> |] [tools=<n> |] [sandbox=<sandbox> |] [readPolicy=advisory |] [tokens=<n> |] [quota=<q> |] [out=<path> |] trace=<path>
```
- `durationMs = max(0, endedAtMs - startedAtMs)`，从单任务监督器或批次 worker 启动算起，包括重试、退避和结果解析，排除排队时间及组级额度查询。展示时换算为秒。
- `retries=`：发生 `network_error` 自动重试时输出重试次数（不含首次尝试，如 `retries=3`）；未重试时省略。
- `model`、`effort` 分开存储，去除首尾空白并转成小写。Codex 优先采用启动横幅中的实际值，缺失时用请求值，再回退到 `gpt-6.3-astra` 和 `low`。OpenCode 保留 provider 和 `#variant`，`effort=""`。AGY 优先使用解析到的模型，只记录实际传入的 effort，未传时为空。仅在展示时拼接为 `model(effort)`。
- `quota=`：可选字段，来自引擎额度查询（Codex 读本地 rollout 快照；OpenCode 仅对 `opencode-go/*` 模型在非超时/非卡死退出后执行独立 ≤6s 共享预算实时查询；agy 调 `agy usage` ≤8s 按模型族输出 `gemini[...]`/`claude[...]`；额度查询不计入 `-TimeoutSec`，组级查询也不计入任务耗时，无可用信息或超时时静默省略）。
- `inline=full`：正文已在下方完整输出，主代理无需重复 `read_file`。
- `inline=summary` 表示交付了显式摘要。`inline=truncated` 表示交付首尾片段，或当前预算进一步裁剪了短答或摘要。两种正文块末尾均附 `[truncated: <原文字符数> chars / <原文行数> lines]`，完整结果见 `out=`。
- `inline=none` 表示静默模式下仅输出元数据。`inline=empty` 表示没有最终正文。
- `verdict=PASS|FAIL|BLOCKED` 仅来自围栏代码块外独占一行的 `VERDICT: PASS` 等声明，允许整行加粗、全角冒号和大小写变化。重复值一致时保留，冲突时省略。该字段不改变状态或退出码，静默模式也显示。

### 5.2 `errorKind` 归因表
| `errorKind` | 触发条件 | 是否附 `[error-hint]` |
| --- | --- | --- |
| `model_unavailable` | `Model unavailable` / `model not found` | 否（透传原文） |
| `quota_exhausted` | `429` / `rate limit` / `insufficient_quota` / `RESOURCE_EXHAUSTED` | 否（透传原文） |
| `auth_failed` | `401` / `403` / `not logged in` / `token expired` | 否（透传原文） |
| `policy_refusal` | `content_filter` / `safety` / `refusal` / `moderation` | 否（透传原文） |
| `network_error` | `ECONNRESET` / `ETIMEDOUT` / `ENOTFOUND` / `fetch failed` / `TLS` | 否（透传原文） |
| `stalled` | 超过 `-IdleTimeoutSec` 零字节输出增长 | 是（内部原因） |
| `timeout` | 超过 `-TimeoutSec` 总超时 | 是（内部原因） |
| `empty_output` | `exit=0` 但无非空最终答复 | 是（内部原因） |
| `incomplete_turn` | `stopReason` 非 `stop`（如 `length`） | 是（内部原因） |
| `process_crash` | 其他非零退出 / `ENOENT` / 崩溃 | 否（透传原文） |

> `network_error` 是唯一会自动重试的类别：`opencode` 默认最多 50 次，`codex` / `agy` 默认 0 次（可用 `-MaxNetworkRetries` / `maxNetworkRetries` 覆盖），重试细节见 §4.4；其余类别永不重试。

### 5.3 孤儿进程段（仅存在存活后代时附加在末尾）
```text
[orphan-processes] count=1 (alive after subagent exited; NOT auto-killed)
- pid=17520 name=pwsh.exe cmd="pwsh" -NoProfile -Command "..."
```

### 5.4 批量输出协议
```text
[dispatch-batch] group=<id> | total=<n> | ok=<n> | failed=<n> | cancelled=<n> | duration=<t>s | [quota=<q>]
- <runId> | <status> | [verdict=<V> |] [errorKind=<k> |] <engine> | <model> | duration=<t>s | [retries=<n> |] [tools=<n> |] [tokens=<n> |] out=<outFile> | trace=<traceFile>
...
[error-tail run=<runId>]
<失败任务错误尾部，按剩余未取消任务数公平分配预算>
[result run=<runId> inline=full|summary|truncated]
<成功任务正文，按剩余成功任务数公平分配预算>
```
组表头和每个任务的元数据按清单原序输出，独立于正文预算。静默模式省略所有正文块。

### 5.5 终态快照与只读检查

单任务和批次 worker 共用终态字段。worker 在释放输出路径前生成快照，将同一份有界数据写入 `runs/<scope>/<runId>.json` 并通过 IPC 发送。IPC 不传完整原文或无界错误详情。若写入失败，协调器收到错误和完整补丁，按 `batchInstanceId` 校验所有权并恢复未完成记录。协调器核对成员终态与计数后才写组终态。`terminationFailed=true` 优先级最高，仍在运行的子进程继续占用路径。

| 字段 | 含义 |
|---|---|
| `inlineKind` | `full`、`summary`、`head-tail` 或 `none` |
| `inlineBody`、`inlineTail` | 短答、摘要或首段，以及仅供首尾模式使用的尾段 |
| `finalTextChars`、`finalTextLines` | 统一 CRLF 和 CR 为 LF，去掉首尾空白后按 UTF-16 码元和行数统计，空正文为 0 / 0 |
| `bodyTruncatedByCap` | 生成快照时是否已省略原文 |
| `verdict`、`errorTail` | 结论枚举或空串，以及最多 1200 字符、8 行的错误尾部 |
| `model`、`effort`、`sessionId` | 规范化模型、有效推理档位及会话标识 |
| `startedAtMs`、`endedAtMs`、`durationMs`、`networkRetries` | 开始、结束、实际耗时及重试次数。重试次数默认 0，退避前更新 |
| `terminationFailed` | 是否未能终止子进程 |

不超过 2000 字符且不超过 40 行的回答完整保存。长答优先提取独占一行的 `<!-- summary -->` 和 `<!-- /summary -->` 之间第一个非空区块，其次查找 `## Summary`、`## 摘要`，到下一个一级或二级标题或文末为止。忽略围栏代码中的标记。摘要最多 1200 字符、20 行。无摘要时保存前 420 字符 / 7 行和后 780 字符 / 13 行，渲染时才加入 `[…]` 或单行的 `…[omitted]…`。`noGuidance=true` 仅关闭提示，仍会提取快照。

`check -Group` 对已完成任务只读注册表，显示可用的 verdict 和每项最多 300 字符、1–4 行的片段，合计最多 2400 字符、32 行。缺字段的旧记录跳过对应内容。批次汇总和已完成任务检查都不回读输出文件或日志。活跃任务继续显示进度及最多 500 字符的问答，失败或指定 `-NoAsk` 时回退到实时 trace 尾部。

---

## 6. 扩展新 Harness 引擎

在 `%USERPROFILE%\.local\lib\dispatch-agent\engines\` 下新建 `<name>.mjs`，导出：

```js
export const name = '<name>';
export const traceExt = 'jsonl'; // 或 'log'

// 可选：stdout 与 stderr 不同文件时派生 stderr 路径；batch.mjs 用它预分配并做路径冲突检测。
export function deriveStderrPath(traceFile) { return traceFile.replace(/\.jsonl$/i, '.stderr.log'); }

/**
 * @param {object} ctx - { engine, promptText, cwd, mode, model, effort, sessionId, outFile, traceFile, timeoutSec, idleTimeoutSec, ephemeral, skipGitCheck, noGuidance, collectQuota, spawnToFiles, readTailLines }
 * @returns {Promise<{
 *   model: string, effort: string,
 *   status: 'ok'|'timeout'|'stalled'|'error'|'empty'|string,
 *   exitCode: number,
 *   durationMs: number,
 *   sessionId?: string,
 *   toolCalls?: number,
 *   tokens?: string,
 *   quota?: string,
 *   stopReason?: string,
 *   finalText: string,
 *   wroteOutFile: boolean,
 *   traceFile: string,
 *   errorDetail?: string
 * }>}
 */
export async function run(ctx) { /* ... */ }

/**
 * 可选：只读侧问。`ctx.traceTail` 为显式 trace 尾部（ctl 同时把它以独立 `[Live Trace Tail]` 头写进 askPrompt）。
 * @param {object} ctx - { sessionId, cwd, model, effort, timeoutSec, traceTail, askPrompt, spawnToFiles, readTailLines }
 * @returns {Promise<{ model: string, status: 'ok'|string, exitCode: number, durationMs: number, answer: string, errorDetail?: string }>}
 */
export async function ask(ctx) { /* ... */ }

/**
 * 可选：只读额度查询（同步或 Promise 均可；失败或无数据返回 null，绝不泄露凭据）。
 * batch.mjs 对每个出现的引擎最多调用一次（6s 独立预算）；opencode 仅在用到 opencode-go/* 时查询，
 * agy 额外接受 family: 'gemini'|'claude'|''。
 * @param {{ sessionId?: string, verbose?: boolean, timeoutMs?: number, family?: string }} [opts]
 * @returns {Promise<{ engine: string, summary: string, plan?: string, limitId?: string, sessionId?: string, updatedAt?: string, ageSec?: number|null } | null> | { engine: string, summary: string, plan?: string, limitId?: string, sessionId?: string, updatedAt?: string, ageSec?: number|null } | null}
 */
export async function getQuota(opts) { /* ... */ }
```

---

## 7. 已知边界与维护注意

1. **COM / DCOM / 系统服务激活的桌面进程不在 Job Object 内**：WPS、Photoshop、AutoCAD 或复用已有 Chrome 实例的父进程是 `svchost.exe` / `explorer.exe`，`job-watch.ps1` 无法捕获，需依赖具体工具自身的租约/实例守卫。
2. **`codex exec resume` 参数限制**：`codex exec resume` 不接受 `-C` 与 `-s`（`cwd` 通过 `spawn` 的 `cwd` 传入，`write` 模式需传 `--dangerously-bypass-approvals-and-sandbox`），已在 `engines/codex.mjs` 中分支处理。
3. **Codex 动态路径**：Codex 每次更新都会更换 `%LOCALAPPDATA%\OpenAI\Codex\bin\<hash>\` 目录名，严禁在任何地方硬编码 hash 路径；统一走 `resolveCodexBin()` 或 `codex.cmd`。
4. **验证命令**：修改任意 `.mjs` 后跑 `node --check` 校验语法；修改任一 `.ps1` 后用 `[System.Management.Automation.Language.Parser]::ParseFile(...)` 校验语法；修改 `job-watch.ps1` 后用脱离句柄的子进程验证 `ORPHAN_COUNT=1` 且 `aliveAfterDetach=True`（测完清理测试进程）。批量改动至少覆盖：预检失败 `exit 2` 且零注册表文件、异构引擎覆盖清理、`cancel -Group` 冻结排队任务、`check -Group` 不修改 `runs/*.json`、弹性组预算 与退出码 `0/1/130`。
