// dispatch-lib/engines/opencode.mjs — OpenCode CLI engine adapter (--format json).
export const DEFAULT_MODEL = 'opencode-go/deepseek-v4.1-flash#max';
import { execFile } from 'node:child_process';
import fs from 'node:fs';
import https from 'node:https';
import os from 'node:os';
import path from 'node:path';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

export const name = 'opencode';
export const traceExt = 'jsonl';

export function deriveStderrPath(traceFile) {
  return /\.jsonl$/i.test(traceFile)
    ? traceFile.replace(/\.jsonl$/i, '.stderr.log')
    : `${traceFile}.stderr.log`;
}

const OPENCODE_GO_USAGE_URLS = [
  'https://opencode.ai/inference/go/v1/usage',
  'https://opencode.ai/zen/go/v1/usage',
];

function safeFiniteNumber(val) {
  if (typeof val === 'number') return Number.isFinite(val) ? val : NaN;
  if (typeof val === 'string' && val.trim() !== '') {
    const n = Number(val);
    return Number.isFinite(n) ? n : NaN;
  }
  return NaN;
}

function formatResetStamp(resetsAtIso, nowMs, includeDateAlways = false) {
  if (typeof resetsAtIso !== 'string' || !resetsAtIso) return '';
  const tsMs = Date.parse(resetsAtIso);
  if (!Number.isFinite(tsMs) || tsMs <= 0) return '';
  const d = new Date(tsMs);
  const now = new Date(nowMs);
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  const sameLocalDay =
    d.getFullYear() === now.getFullYear() &&
    d.getMonth() === now.getMonth() &&
    d.getDate() === now.getDate();
  if (!includeDateAlways && sameLocalDay) {
    return `${hh}:${mm}`;
  }
  const mo = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${mo}-${day} ${hh}:${mm}`;
}

export function formatQuotaSummary(usage, nowMs = Date.now(), { verbose = false } = {}) {
  if (!usage || typeof usage !== 'object' || Array.isArray(usage)) return '';
  const specs = [
    { key: 'rolling', label: '5h', alwaysReset: true, longWindow: false },
    { key: 'weekly', label: '7d', alwaysReset: false, longWindow: true },
    { key: 'monthly', label: '30d', alwaysReset: false, longWindow: true },
  ];
  const parts = [];
  for (const spec of specs) {
    const bucket = usage[spec.key];
    if (!bucket || typeof bucket !== 'object' || Array.isArray(bucket)) continue;
    const rawStatus = typeof bucket.status === 'string' ? bucket.status.trim().toLowerCase() : '';
    const isNonOkStatus = rawStatus.length > 0 && rawStatus !== 'ok';
    const pct = safeFiniteNumber(bucket.percent);
    if (!Number.isFinite(pct) && !isNonOkStatus) continue;

    const resetsMs = typeof bucket.resetsAt === 'string' ? Date.parse(bucket.resetsAt) : NaN;
    if (Number.isFinite(resetsMs) && resetsMs > 0 && resetsMs <= nowMs) {
      parts.push(`${spec.label}:reset`);
      continue;
    }

    if (isNonOkStatus) {
      const safeStatus = rawStatus.replace(/[^a-z0-9_-]/g, '') || 'limited';
      const stamp = formatResetStamp(bucket.resetsAt, nowMs, verbose && spec.longWindow);
      parts.push(stamp ? `${spec.label}:${safeStatus}(${stamp})` : `${spec.label}:${safeStatus}`);
      continue;
    }

    const rem = Math.max(0, Math.min(100, Math.round(100 - pct)));
    if (spec.alwaysReset || verbose || rem <= 20) {
      const stamp = formatResetStamp(bucket.resetsAt, nowMs, verbose && spec.longWindow);
      if (stamp) {
        parts.push(`${spec.label}:${rem}%rem(${stamp})`);
        continue;
      }
    }
    parts.push(`${spec.label}:${rem}%rem`);
  }
  return parts.join(',');
}

async function resolveOpenCodeGoToken(timeoutMs = 5000) {
  if (timeoutMs < 200) return '';
  try {
    const bin = resolveOpenCodeBin();
    const { stdout } = await execFileAsync(bin, ['auth', 'export', '--standalone'], {
      encoding: 'utf8',
      timeout: timeoutMs,
      maxBuffer: 2 * 1024 * 1024,
      windowsHide: true,
    });
    const parsed = JSON.parse(stdout);
    const items = Array.isArray(parsed) ? parsed : [];
    const goItems = items.filter(
      (x) => x && typeof x === 'object' && x.integrationID === 'opencode-go' && typeof x.value?.key === 'string' && x.value.key.trim().length > 0
    );
    const picked = goItems.find((x) => x.active === true) || goItems[0];
    return picked ? picked.value.key.trim() : '';
  } catch {
    return '';
  }
}

// Use node:https with agent:false + Connection:close instead of global fetch() to avoid
// Windows libuv UV_HANDLE_CLOSING assertion crashes when dispatch.mjs calls process.exit().
function httpsGetJson(url, token, timeoutMs) {
  return new Promise((resolve) => {
    if (timeoutMs < 200) {
      resolve(null);
      return;
    }
    let settled = false;
    const finish = (val) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve(val);
    };

    let req;
    const timer = setTimeout(() => {
      try { req?.destroy(); } catch {}
      finish(null);
    }, timeoutMs);
    timer.unref?.();

    try {
      req = https.get(
        url,
        {
          agent: false,
          headers: {
            Authorization: `Bearer ${token}`,
            Accept: 'application/json',
            Connection: 'close',
          },
        },
        (res) => {
          const chunks = [];
          let totalBytes = 0;
          const MAX_BYTES = 256 * 1024;
          res.on('data', (chunk) => {
            totalBytes += chunk.length;
            if (totalBytes <= MAX_BYTES) chunks.push(chunk);
            else {
              try { res.destroy(); } catch {}
              finish(null);
            }
          });
          res.on('end', () => {
            if (res.statusCode !== 200) {
              finish(null);
              return;
            }
            try {
              const data = JSON.parse(Buffer.concat(chunks).toString('utf8'));
              finish(data);
            } catch {
              finish(null);
            }
          });
          res.on('error', () => finish(null));
        }
      );
      req.on('error', () => finish(null));
    } catch {
      finish(null);
    }
  });
}

export async function getQuota({ verbose = false, timeoutMs = 8000 } = {}) {
  const budgetMs = Number.isFinite(timeoutMs) && timeoutMs > 0 ? timeoutMs : 8000;
  const deadline = Date.now() + budgetMs;

  const token = await resolveOpenCodeGoToken(Math.max(0, deadline - Date.now()));
  if (!token) return null;

  for (const url of OPENCODE_GO_USAGE_URLS) {
    const remainingMs = deadline - Date.now();
    if (remainingMs < 200) break;
    const data = await httpsGetJson(url, token, remainingMs);
    if (!data || typeof data !== 'object' || !data.usage || typeof data.usage !== 'object' || Array.isArray(data.usage)) {
      continue;
    }
    const nowMs = Date.now();
    const summary = formatQuotaSummary(data.usage, nowMs, { verbose });
    if (!summary) continue;
    return {
      engine: name,
      summary,
      plan: 'go',
      updatedAt: new Date(nowMs).toISOString(),
      ageSec: 0,
    };
  }
  return null;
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
    const lines = headBuf.subarray(0, bytesRead).toString('utf8').split(/\r?\n/);
    for (const raw of lines) {
      const line = raw.trim();
      if (!line) continue;
      try {
        const ev = JSON.parse(line);
        if (ev && typeof ev.sessionID === 'string' && ev.sessionID) return ev.sessionID;
      } catch {}
    }
    return '';
  } catch {
    return '';
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
}

export function resolveOpenCodeBin() {
  if (process.env.OPENCODE_BIN && fs.existsSync(process.env.OPENCODE_BIN)) {
    return process.env.OPENCODE_BIN;
  }
  const p = path.join(process.env.LOCALAPPDATA || '', 'Programs', 'ai.opencode.desktop', 'resources', 'opencode-cli.exe');
  if (fs.existsSync(p)) return p;
  throw new Error(`OpenCode CLI not found: ${p}`);
}

function parseJsonlTrace(traceFile) {
  let sessionId = '';
  let toolCalls = 0;
  let lastStopReason = '';
  let totalTokensSum = 0;
  let currentStepTexts = [];
  let lastNonEmptyStepText = '';
  const errorEvents = [];
  const nonJsonLines = [];

  if (!fs.existsSync(traceFile)) {
    return { sessionId, toolCalls, lastStopReason, totalTokens: '', finalText: '', errorEvents, nonJsonLines };
  }

  const content = fs.readFileSync(traceFile, 'utf8');
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line) continue;
    let ev;
    try {
      ev = JSON.parse(line);
    } catch {
      nonJsonLines.push(line);
      continue;
    }
    if (!ev || typeof ev !== 'object') continue;

    if (ev.sessionID && !sessionId) sessionId = ev.sessionID;

    if (ev.type === 'step_start') {
      currentStepTexts = [];
    } else if (ev.type === 'tool_use') {
      toolCalls += 1;
    } else if (ev.type === 'text') {
      const t = ev.part?.text;
      if (typeof t === 'string' && t.length > 0) {
        currentStepTexts.push(t);
        lastNonEmptyStepText = currentStepTexts.join('');
      }
    } else if (ev.type === 'step_finish') {
      if (ev.part?.reason) lastStopReason = ev.part.reason;
      const tok = ev.part?.tokens;
      if (tok && typeof tok === 'object') {
        const sum = (tok.input || 0) + (tok.output || 0) + (tok.reasoning || 0);
        if (sum > 0) totalTokensSum += sum;
      }
    } else if (ev.type === 'error') {
      errorEvents.push(JSON.stringify(ev.error || ev));
    }
  }

  return {
    sessionId,
    toolCalls,
    lastStopReason,
    totalTokens: totalTokensSum > 0 ? String(totalTokensSum) : '',
    finalText: lastNonEmptyStepText,
    errorEvents,
    nonJsonLines,
  };
}

export async function run(ctx) {
  const bin = resolveOpenCodeBin();
  const model = ctx.model?.trim() || DEFAULT_MODEL;

  const args = ['run', '--standalone', '-m', model, '--archived', '--format', 'json'];
  if (ctx.sessionId) args.push('--session', ctx.sessionId);
  if (ctx.mode === 'write') args.push('--auto');

  const stderrFile = deriveStderrPath(ctx.traceFile);
  const execRes = await ctx.spawnToFiles(bin, args, {
    cwd: ctx.cwd,
    input: ctx.promptText,
    stdoutFile: ctx.traceFile,
    stderrFile,
    timeoutSec: ctx.timeoutSec,
    idleTimeoutSec: ctx.idleTimeoutSec,
    env: { ...process.env, PYTHONUTF8: '1', PYTHONIOENCODING: 'utf-8' },
  });

  // Clean up empty stderr file to avoid clutter
  let stderrTail = '';
  if (fs.existsSync(stderrFile)) {
    if (fs.statSync(stderrFile).size === 0) {
      try { fs.unlinkSync(stderrFile); } catch {}
    } else {
      stderrTail = ctx.readTailLines(stderrFile, 15);
    }
  }

  const parsed = parseJsonlTrace(ctx.traceFile);

  let status = 'ok';
  if (execRes.stalled) status = 'stalled';
  else if (execRes.timedOut) status = 'timeout';
  else if (execRes.exitCode !== 0 || parsed.errorEvents.length > 0) status = 'error';
  else if (!parsed.finalText.trim()) status = 'empty';
  else if (parsed.lastStopReason && parsed.lastStopReason !== 'stop') status = `ended:${parsed.lastStopReason}`;

  const errorDetail = status !== 'ok'
    ? [execRes.spawnError, stderrTail, parsed.errorEvents.slice(-10).join('\n'), parsed.nonJsonLines.slice(-10).join('\n')].filter(Boolean).join('\n')
    : '';

  let quota = '';
  if (ctx.collectQuota !== false && model.startsWith('opencode-go/') && !execRes.timedOut && !execRes.stalled) {
    try {
      const q = await getQuota({ verbose: false, timeoutMs: 6000 });
      if (q?.summary) quota = q.summary;
    } catch {}
  }

  return {
    model: model.toLowerCase(),
    effort: '',
    terminationFailed: execRes.terminationFailed === true,
    status,
    exitCode: execRes.exitCode,
    durationMs: execRes.durationMs,
    sessionId: parsed.sessionId,
    toolCalls: parsed.toolCalls,
    tokens: parsed.totalTokens,
    ...(quota ? { quota } : {}),
    finalText: parsed.finalText,
    wroteOutFile: false,
    traceFile: ctx.traceFile,
    errorDetail,
  };
}

export async function ask(ctx) {
  const bin = resolveOpenCodeBin();
  const model = ctx.model || 'opencode-go/deepseek-v4.1-flash';
  // Unique per-call directory: concurrent asks from the same PID can never collide.
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dispatch-opencode-ask-'));
  const tmpTrace = path.join(tmpDir, 'trace.jsonl');
  const tmpErr = path.join(tmpDir, 'stderr.log');

  // Omit --auto to keep forked side-question strictly non-mutating
  const args = [
    'run', '--standalone',
    '-m', model,
    '--archived',
    '--format', 'json',
    '--session', ctx.sessionId,
    '--fork',
  ];

  try {
    const execRes = await ctx.spawnToFiles(bin, args, {
      cwd: ctx.cwd,
      input: ctx.askPrompt,
      stdoutFile: tmpTrace,
      stderrFile: tmpErr,
      timeoutSec: ctx.timeoutSec || 120,
      idleTimeoutSec: 0,
      env: { ...process.env, PYTHONUTF8: '1', PYTHONIOENCODING: 'utf-8' },
    });

    const parsed = parseJsonlTrace(tmpTrace);
    const stderrTail = fs.existsSync(tmpErr) && fs.statSync(tmpErr).size > 0
      ? ctx.readTailLines(tmpErr, 12)
      : '';
    const answer = (parsed.finalText || '').trim();
    const ok = !execRes.timedOut && execRes.exitCode === 0 && parsed.errorEvents.length === 0 && answer.length > 0;
    const errorDetail = ok
      ? ''
      : [execRes.spawnError, stderrTail, parsed.errorEvents.slice(-5).join('\n'), parsed.nonJsonLines.slice(-5).join('\n')].filter(Boolean).join('\n');

    return {
      model,
      status: execRes.timedOut ? 'timeout' : (ok ? 'ok' : 'error'),
      exitCode: execRes.exitCode,
      durationMs: execRes.durationMs,
      answer,
      errorDetail,
    };
  } finally {
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch {}
  }
}
