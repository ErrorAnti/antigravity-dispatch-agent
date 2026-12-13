// dispatch-lib/engines/agy.mjs — Antigravity CLI (agy.exe) engine adapter.
//
// Prompt transport: `--input-format stream-json` NDJSON on stdin
//   {"event":"user","message":{"role":"user","content":[{"type":"text","text":"..."}]}}
// (no 32KB Windows command-line limit, no shell escaping). `--print <prompt>` is kept as a
// last-resort fallback for builds that reject stream-json input.
//
// Modes (verified on this machine, agy 1.5.25):
//   read  : default `request-review` permission mode — headless auto-denies every mutating tool
//           (`write_file`, `command`, ...) instead of blocking on an interactive prompt, so a
//           read run can never hang. `--mode auto` / `--sandbox` are NOT usable here because
//           Windows process sandboxing requires Win11 24H2 + Aug-2026 update; `--mode auto`
//           only prints "not available ... continuing in the default mode".
//   write : `--mode accept-edits --dangerously-skip-permissions` (auto-approves edits + commands).
import { execFile } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

export const name = 'agy';
export const traceExt = 'jsonl';

export const DEFAULT_MODEL = 'gemini-4-hydrogen-low';

const MAX_TRACE_PARSE_BYTES = 8 * 1024 * 1024;

const READ_ONLY_PREFIX = [
  '[Read-only run] Do not create, modify, or delete files; do not run shell commands or any',
  'mutating tool. Inspect code with read-only tools (view_file / list_dir / grep_search) if needed,',
  'then answer in text.',
  '',
  '',
].join('\n');

const OK_FINISH_REASONS = new Set([
  '', 'stop', 'end_turn', 'complete', 'completed', 'success', 'finish', 'finished', 'stop_sequence',
]);

export function resolveAgyBin() {
  if (process.env.AGY_BIN && fs.existsSync(process.env.AGY_BIN)) {
    return process.env.AGY_BIN;
  }
  const p = path.join(process.env.LOCALAPPDATA || '', 'agy', 'bin', 'agy.exe');
  if (fs.existsSync(p)) return p;
  return 'agy.exe';
}

// Stream-json stdin framing: one NDJSON "user" turn per line.
function buildStreamInput(text) {
  return JSON.stringify({
    event: 'user',
    message: { role: 'user', content: [{ type: 'text', text }] },
  }) + '\n';
}

const READ_ONLY_SETTINGS = JSON.stringify({ agentMode: '', toolPermission: 'request-review' });

function buildArgs({ model, effort, mode, sessionId }) {
  const args = [
    '--input-format', 'stream-json',
    '--output-format', 'stream-json',
    '--model', model,
    '--disable-slash-commands',
  ];
  if (effort) args.push('--effort', effort);
  if (sessionId) args.push('--resume', sessionId);
  if (mode === 'write') {
    args.push('--mode', 'accept-edits', '--dangerously-skip-permissions');
  } else {
    // Explicitly lock read/ask runs to request-review regardless of user's global settings.json.
    args.push('--settings', READ_ONLY_SETTINGS);
  }
  return args;
}

export function deriveStderrPath(traceFile) {
  return /\.jsonl$/i.test(traceFile)
    ? traceFile.replace(/\.jsonl$/i, '.stderr.log')
    : `${traceFile}.stderr.log`;
}

function readTraceText(traceFile) {
  if (!traceFile) return '';
  let fd;
  try {
    fd = fs.openSync(traceFile, 'r');
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.size === 0) return '';
    const readSize = Math.min(stat.size, MAX_TRACE_PARSE_BYTES);
    const startOffset = stat.size - readSize;
    const buf = Buffer.alloc(readSize);
    const bytesRead = fs.readSync(fd, buf, 0, readSize, startOffset);
    let text = buf.subarray(0, bytesRead).toString('utf8');
    if (startOffset > 0) {
      // Drop the (possibly truncated) first line when we started mid-file.
      const firstNl = text.indexOf('\n');
      text = firstNl >= 0 ? text.slice(firstNl + 1) : '';
    }
    return text;
  } catch {
    return '';
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
}

function parseJsonlTrace(traceFile) {
  let sessionId = '';
  let resultStatus = '';
  let resultError = '';
  let finishedReason = '';
  let tokens = '';
  let model = '';
  let deniedActions = [];
  let resultResponse = '';
  let hasResultEvent = false;
  let eventCount = 0;
  const toolSteps = new Set();
  const responseSegments = []; // [{ stepIndex, text }] in arrival order
  const errorEvents = [];
  const nonJsonLines = [];

  const content = readTraceText(traceFile);
  if (!content) {
    return {
      eventCount, hasResultEvent, sessionId, model, tokens, resultStatus, resultError, deniedActions,
      finishedReason, toolCalls: 0, finalText: '', errorEvents, nonJsonLines,
    };
  }

  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    let ev;
    try {
      ev = JSON.parse(line);
    } catch {
      nonJsonLines.push(line.slice(0, 300));
      continue;
    }
    if (!ev || typeof ev !== 'object') continue;
    eventCount += 1;

    if (typeof ev.conversation_id === 'string' && ev.conversation_id && !sessionId) {
      sessionId = ev.conversation_id;
    }
    if (ev.event === 'init' && typeof ev.init === 'object' && ev.init) {
      if (typeof ev.init.model === 'string' && ev.init.model) model = ev.init.model;
      continue;
    }
    if (ev.event === 'error' || (ev.error && !ev.result)) {
      const errObj = ev.error;
      const errMsg = typeof errObj === 'string'
        ? errObj
        : (typeof errObj?.message === 'string' ? errObj.message : JSON.stringify(errObj || ev).slice(0, 300));
      if (errMsg) errorEvents.push(errMsg);
      continue;
    }

    const step = ev.step_update;
    if (step && typeof step === 'object') {
      if (typeof step.conversation_id === 'string' && step.conversation_id && !sessionId) {
        sessionId = step.conversation_id;
      }
      const type = typeof step.step_type === 'string' ? step.step_type : '';
      if (type === 'tool') {
        if (Number.isFinite(step.step_index)) toolSteps.add(step.step_index);
        if (step.state === 'ERROR') {
          const msg = step.tool_info?.error?.message;
          if (typeof msg === 'string' && msg) {
            errorEvents.push(`${step.tool_name || step.tool_info?.name || 'tool'}: ${msg}`);
          }
        }
      } else if (type === 'agent_response' && typeof step.text_delta === 'string' && step.text_delta) {
        const idx = Number.isFinite(step.step_index) ? step.step_index : -1;
        const last = responseSegments.length > 0 ? responseSegments[responseSegments.length - 1] : null;
        if (last && last.stepIndex === idx) {
          last.text += step.text_delta;
        } else {
          responseSegments.push({ stepIndex: idx, text: step.text_delta });
        }
      }
      continue;
    }

    const res = ev.result;
    if (res && typeof res === 'object') {
      hasResultEvent = true;
      if (typeof res.conversation_id === 'string' && res.conversation_id) sessionId = res.conversation_id;
      if (typeof res.status === 'string') resultStatus = res.status;
      if (typeof res.error === 'string') resultError = res.error;
      if (typeof res.finished_reason === 'string') finishedReason = res.finished_reason;
      if (typeof res.response === 'string' && res.response.length > 0) resultResponse = res.response;
      if (Array.isArray(res.denied_actions)) deniedActions = res.denied_actions;
      const usage = res.usage;
      if (usage && typeof usage === 'object') {
        const total = Number(usage.total_tokens);
        if (Number.isFinite(total) && total > 0) {
          tokens = String(total);
        } else {
          const sum = Number(usage.input_tokens || 0) + Number(usage.output_tokens || 0) + Number(usage.thinking_tokens || 0);
          if (Number.isFinite(sum) && sum > 0) tokens = String(sum);
        }
      }
    }
  }

  // Fallback final text (run killed before the `result` event): latest non-empty agent_response segment.
  let finalText = resultResponse;
  if (!finalText && responseSegments.length > 0) {
    for (let i = responseSegments.length - 1; i >= 0; i--) {
      if (responseSegments[i].text.trim()) {
        finalText = responseSegments[i].text;
        break;
      }
    }
  }

  return {
    eventCount,
    hasResultEvent,
    sessionId,
    model,
    tokens,
    resultStatus,
    resultError,
    deniedActions,
    finishedReason,
    toolCalls: toolSteps.size,
    finalText,
    errorEvents,
    nonJsonLines,
  };
}

export function extractSessionId(traceFile) {
  if (!traceFile) return '';
  let fd;
  try {
    fd = fs.openSync(traceFile, 'r');
    const stat = fs.fstatSync(fd);
    if (stat.size === 0) return '';
    const headBuf = Buffer.alloc(Math.min(stat.size, 16384));
    const bytesRead = fs.readSync(fd, headBuf, 0, headBuf.length, 0);
    // conversation_id is on the very first `init` line; regex works even on a partial line.
    const m = headBuf.subarray(0, bytesRead).toString('utf8').match(/"conversation_id"\s*:\s*"([^"]+)"/);
    return m ? m[1] : '';
  } catch {
    return '';
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
}

// ---------------------------------------------------------------- quota (`agy usage`)

function windowKeyFromLabel(label) {
  const l = String(label || '').toLowerCase();
  if (l.includes('five hour')) return '5h';
  if (l.includes('weekly')) return '7d';
  if (l.includes('daily')) return '1d';
  if (l.includes('monthly')) return '30d';
  return l.split(/\s+/)[0] || '?';
}

function groupKeyFromLabel(label) {
  const l = String(label || '').toLowerCase();
  if (l.includes('gemini')) return 'gemini';
  if (l.includes('claude') || l.includes('gpt')) return 'claude';
  return l.split(/\s+/)[0] || 'other';
}

export function parseUsageTable(stdout) {
  const rows = [];
  if (typeof stdout !== 'string' || !stdout.trim()) return rows;
  for (const rawLine of stdout.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    const cells = line.split('\t').map((c) => c.trim());
    if (cells.length < 3) continue;
    const pctMatch = cells[2].match(/(-?\d+(?:\.\d+)?)\s*%/);
    if (!pctMatch) continue;
    const pct = Number(pctMatch[1]);
    if (!Number.isFinite(pct)) continue;
    rows.push({
      group: groupKeyFromLabel(cells[0]),
      groupLabel: cells[0],
      window: windowKeyFromLabel(cells[1]),
      remainingPct: Math.max(0, Math.min(100, Math.round(pct))),
      resetIso: cells[3] || '',
    });
  }
  return rows;
}

function formatResetStamp(resetIso, nowMs) {
  if (typeof resetIso !== 'string' || !resetIso) return '';
  const tsMs = Date.parse(resetIso);
  // Epoch placeholders (1970-01-01T00:00:00Z) mean "no reset scheduled".
  if (!Number.isFinite(tsMs) || tsMs <= 0) return '';
  const d = new Date(tsMs);
  const now = new Date(nowMs);
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  const sameLocalDay =
    d.getFullYear() === now.getFullYear() &&
    d.getMonth() === now.getMonth() &&
    d.getDate() === now.getDate();
  if (sameLocalDay) return `${hh}:${mm}`;
  const mo = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${mo}-${day} ${hh}:${mm}`;
}

export function formatQuotaSummary(rows, nowMs = Date.now(), { verbose = false, family = '' } = {}) {
  if (!Array.isArray(rows) || rows.length === 0) return '';
  const groups = new Map();
  for (const row of rows) {
    if (!row) continue;
    if (family && row.group !== family) continue;
    if (!groups.has(row.group)) groups.set(row.group, []);
    groups.get(row.group).push(row);
  }
  const parts = [];
  for (const [group, items] of groups) {
    const cells = [];
    const ordered = items.slice().sort((a, b) => {
      const rank = (w) => (w === '5h' ? 0 : (w === '7d' ? 1 : 2));
      return rank(a.window) - rank(b.window);
    });
    for (const item of ordered) {
      const showReset = item.window === '5h' || verbose || item.remainingPct <= 20;
      const stamp = showReset ? formatResetStamp(item.resetIso, nowMs) : '';
      cells.push(stamp ? `${item.window}:${item.remainingPct}%rem(${stamp})` : `${item.window}:${item.remainingPct}%rem`);
    }
    if (cells.length > 0) parts.push(`${group}[${cells.join(',')}]`);
  }
  return parts.join(',');
}

export function familyForModel(model) {
  const m = String(model || '').toLowerCase();
  if (m.startsWith('claude') || m.startsWith('gpt')) return 'claude';
  if (m.startsWith('gemini')) return 'gemini';
  return '';
}

export async function getQuota({ sessionId = '', verbose = false, timeoutMs = 10000, family = '' } = {}) {
  const budget = Number.isFinite(timeoutMs) && timeoutMs > 0 ? Math.min(timeoutMs, 12000) : 10000;
  const deadline = Date.now() + budget;
  const bin = resolveAgyBin();

  // `agy usage` occasionally fails with a transient "Eligibility check failed ... EOF" during its
  // auth precheck; one cheap retry stays inside the shared <=6s budget.
  for (let attempt = 0; attempt < 2; attempt++) {
    const remainingMs = deadline - Date.now();
    if (remainingMs < 800) break;
    try {
      const { stdout } = await execFileAsync(bin, ['usage'], {
        encoding: 'utf8',
        timeout: remainingMs,
        maxBuffer: 256 * 1024,
        windowsHide: true,
      });
      const nowMs = Date.now();
      const summary = formatQuotaSummary(parseUsageTable(stdout || ''), nowMs, { verbose, family });
      if (!summary) return null;
      return {
        engine: name,
        summary,
        updatedAt: new Date(nowMs).toISOString(),
        ageSec: 0,
        ...(sessionId ? { sessionId } : {}),
      };
    } catch {
      // retry once while budget remains
    }
  }
  return null;
}

// ---------------------------------------------------------------- run

function buildErrorDetail({ execRes, parsed, stderrTail }) {
  const denied = Array.isArray(parsed.deniedActions) && parsed.deniedActions.length > 0
    ? `denied_actions=${parsed.deniedActions.map((d) => (typeof d === 'string' ? d : d?.action || d?.display_name)).filter(Boolean).join(',')}`
    : '';
  return [
    execRes.spawnError,
    parsed.resultStatus === 'ERROR' ? parsed.resultError : '',
    denied,
    stderrTail,
    parsed.errorEvents.slice(-5).join('\n'),
    parsed.nonJsonLines.slice(-5).join('\n'),
  ].filter(Boolean).join('\n');
}

export async function run(ctx) {
  const bin = resolveAgyBin();
  const model = ctx.model?.trim() || DEFAULT_MODEL;
  const effort = ctx.effort?.trim().toLowerCase() || '';

  const rawPrompt = ctx.promptText || '';
  const promptText = ctx.mode === 'write' ? rawPrompt : `${READ_ONLY_PREFIX}${rawPrompt}`;

  const stderrFile = deriveStderrPath(ctx.traceFile);
  const spawnOpts = {
    cwd: ctx.cwd,
    stdoutFile: ctx.traceFile,
    stderrFile,
    timeoutSec: ctx.timeoutSec,
    idleTimeoutSec: ctx.idleTimeoutSec,
  };

  const execRes = await ctx.spawnToFiles(
    bin,
    buildArgs({ model, effort, mode: ctx.mode, sessionId: ctx.sessionId }),
    { ...spawnOpts, input: buildStreamInput(promptText) }
  );

  const parsed = parseJsonlTrace(ctx.traceFile);

  let stderrTail = '';
  if (fs.existsSync(stderrFile)) {
    if (fs.statSync(stderrFile).size === 0) {
      try { fs.unlinkSync(stderrFile); } catch {}
    } else {
      stderrTail = ctx.readTailLines(stderrFile, 15);
    }
  }

  let status = 'ok';
  if (execRes.stalled) status = 'stalled';
  else if (execRes.timedOut) status = 'timeout';
  else if (execRes.exitCode !== 0 || parsed.resultStatus === 'ERROR') status = 'error';
  else if (!parsed.hasResultEvent) status = 'incomplete_turn';
  else if (parsed.finishedReason && !OK_FINISH_REASONS.has(parsed.finishedReason.toLowerCase())) {
    status = `ended:${parsed.finishedReason}`;
  } else if (!parsed.finalText.trim()) status = 'empty';

  const errorDetail = status !== 'ok'
    ? buildErrorDetail({ execRes, parsed, stderrTail })
    : '';

  let quota = '';
  if (ctx.collectQuota !== false && !execRes.timedOut && !execRes.stalled) {
    try {
      const q = await getQuota({ verbose: false, timeoutMs: 8000, family: familyForModel(model) });
      if (q?.summary) quota = q.summary;
    } catch {}
  }

  return {
    model: (parsed.model.trim() || model).toLowerCase(),
    effort,
    status,
    exitCode: execRes.exitCode,
    durationMs: execRes.durationMs,
    sessionId: parsed.sessionId,
    toolCalls: parsed.toolCalls,
    tokens: parsed.tokens,
    ...(quota ? { quota } : {}),
    ...(parsed.finishedReason ? { stopReason: parsed.finishedReason } : {}),
    finalText: parsed.finalText,
    wroteOutFile: false,
    traceFile: ctx.traceFile,
    terminationFailed: execRes.terminationFailed === true,
    errorDetail,
  };
}

// ---------------------------------------------------------------- ask (side question)

// `agy` has no fork-while-running: `--resume <id>` on a live conversation appends a real turn to
// that conversation (mutating it) and would collide with the in-flight run. So `ask` starts a
// fresh, non-resumed, non-mutating turn that answers strictly from the prompt + [Live Trace Tail].
export async function ask(ctx) {
  const bin = resolveAgyBin();
  const model = ctx.model || DEFAULT_MODEL;
  const effort = ctx.effort || '';

  // Reject queries that lack a live trace tail so callers aren't misled into thinking the
  // answer came from the target session history.
  // - Explicit `traceTail` (present, even if empty) is authoritative: an empty value means
  //   "no trace", and must NEVER be satisfied by a `[Live Trace Tail]` marker inside the
  //   user's own question text.
  // - Only legacy callers that omit the field entirely fall back to the marker scan.
  const hasExplicitTraceField = ctx.traceTail !== undefined;
  const explicitTrace = hasExplicitTraceField ? String(ctx.traceTail ?? '') : '';
  const hasTrace = hasExplicitTraceField
    ? Boolean(explicitTrace.trim())
    : Boolean(ctx.askPrompt && /\[Live Trace Tail\b/.test(ctx.askPrompt));
  if (!hasTrace) {
    return {
      model,
      status: 'trace_unavailable',
      exitCode: 1,
      durationMs: 0,
      answer: '',
      errorDetail: 'agy ask requires a live trace tail (use -RunId for a tracked run; detached -SessionId queries without trace are unsupported).',
    };
  }

  // Unique per-call directory: concurrent asks from the same PID can never collide.
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dispatch-agy-ask-'));
  const tmpTrace = path.join(tmpDir, 'trace.jsonl');
  const tmpErr = path.join(tmpDir, 'stderr.log');
  const timeoutSec = ctx.timeoutSec || 120;

  // Direct callers may pass only `traceTail`; inject it into the prompt so the model can
  // actually see it (ctl.mjs already embeds it and must not get a duplicate block).
  let askPromptText = String(ctx.askPrompt || '');
  if (hasExplicitTraceField && explicitTrace.trim() && !askPromptText.includes(explicitTrace)) {
    askPromptText += `\n\n[Live Trace Tail]\n\`\`\`\n${explicitTrace}\n\`\`\``;
  }

  const promptText = [
    '[Read-only side question] No tools, no shell commands, no file access.',
    'Answer strictly from the question and the [Live Trace Tail] context below;',
    'if something is not yet known or still in progress, say so explicitly.',
    '',
    askPromptText,
  ].join('\n');

  try {
    const execRes = await ctx.spawnToFiles(bin, buildArgs({ model, effort, mode: 'read' }), {
      cwd: ctx.cwd,
      input: buildStreamInput(promptText),
      stdoutFile: tmpTrace,
      stderrFile: tmpErr,
      timeoutSec,
      idleTimeoutSec: 0,
      signal: ctx.signal || null,
    });

    const parsed = parseJsonlTrace(tmpTrace);
    const stderrTail = fs.existsSync(tmpErr) && fs.statSync(tmpErr).size > 0
      ? ctx.readTailLines(tmpErr, 12)
      : '';
    const answer = (parsed.finalText || '').trim();
    const finishBad = parsed.finishedReason && !OK_FINISH_REASONS.has(parsed.finishedReason.toLowerCase());
    const ok = !execRes.timedOut && !execRes.stalled && execRes.exitCode === 0 &&
      parsed.hasResultEvent && parsed.resultStatus !== 'ERROR' && !finishBad && answer.length > 0;
    const errorDetail = ok
      ? ''
      : buildErrorDetail({ execRes, parsed, stderrTail });

    return {
      model: parsed.model || model,
      status: execRes.timedOut ? 'timeout' : (execRes.stalled ? 'stalled' : (ok ? 'ok' : (finishBad ? `ended:${parsed.finishedReason}` : (!parsed.hasResultEvent && execRes.exitCode === 0 ? 'incomplete_turn' : 'error')))),
      exitCode: execRes.exitCode,
      durationMs: execRes.durationMs,
      answer,
      errorDetail,
    };
  } finally {
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch {}
  }
}
