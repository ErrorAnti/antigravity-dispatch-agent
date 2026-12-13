// dispatch-lib/engines/codex.mjs — OpenAI Codex CLI engine adapter.
export const DEFAULT_MODEL = 'gpt-6.3-astra';
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

export const name = 'codex';
export const traceExt = 'log';

// Codex exec shares one stream for stdout/stderr output.
export function deriveStderrPath(traceFile) {
  return traceFile;
}

export function resolveCodexBin() {
  if (process.env.CODEX_BIN && fs.existsSync(process.env.CODEX_BIN)) {
    return process.env.CODEX_BIN;
  }
  const baseDir = path.join(process.env.LOCALAPPDATA || '', 'OpenAI', 'Codex', 'bin');
  if (fs.existsSync(baseDir)) {
    const candidates = fs.readdirSync(baseDir, { withFileTypes: true })
      .filter((d) => d.isDirectory())
      .map((d) => path.join(baseDir, d.name, 'codex.exe'))
      .filter((p) => fs.existsSync(p))
      .map((p) => ({ p, mtime: fs.statSync(p).mtimeMs }))
      .sort((a, b) => b.mtime - a.mtime);
    if (candidates.length > 0) return candidates[0].p;
  }
  throw new Error('Codex CLI not found under %LOCALAPPDATA%\\OpenAI\\Codex\\bin\\*\\codex.exe');
}

export function getCodexHome() {
  return process.env.CODEX_HOME || path.join(os.homedir(), '.codex');
}

function getSessionsRoot() {
  return path.join(getCodexHome(), 'sessions');
}

function isSafeRolloutFile(filePath, sessionsRootReal) {
  try {
    const lst = fs.lstatSync(filePath);
    if (lst.isSymbolicLink() || !lst.isFile()) return null;
    if (sessionsRootReal) {
      const real = fs.realpathSync(filePath);
      const rel = path.relative(sessionsRootReal, real);
      if (rel.startsWith('..') || path.isAbsolute(rel)) return null;
    }
    return lst;
  } catch {
    return null;
  }
}

function listDateDirsDesc(rootDir) {
  if (!fs.existsSync(rootDir)) return [];
  const dirs = [];
  const readMatchingDirsDesc = (parent, re) => {
    try {
      return fs.readdirSync(parent, { withFileTypes: true })
        .filter((d) => d.isDirectory() && !d.isSymbolicLink() && re.test(d.name))
        .map((d) => d.name)
        .sort((a, b) => b.localeCompare(a));
    } catch {
      return [];
    }
  };
  for (const year of readMatchingDirsDesc(rootDir, /^\d{4}$/)) {
    const yearDir = path.join(rootDir, year);
    for (const month of readMatchingDirsDesc(yearDir, /^\d{2}$/)) {
      const monthDir = path.join(yearDir, month);
      for (const day of readMatchingDirsDesc(monthDir, /^\d{2}$/)) {
        dirs.push(path.join(monthDir, day));
      }
    }
  }
  return dirs;
}

function extractSessionIdFromRolloutPath(filePath) {
  const base = path.basename(filePath, '.jsonl');
  const m = base.match(/^rollout-\d{4}-\d{2}-\d{2}T\d{2}-\d{2}-\d{2}-(.+)$/);
  return m ? m[1] : '';
}

function findRolloutsBySessionId(sessionId) {
  if (!sessionId) return [];
  const root = getSessionsRoot();
  let rootReal = '';
  try { rootReal = fs.realpathSync(root); } catch { return []; }
  const hits = [];
  for (const dayDir of listDateDirsDesc(root)) {
    let files;
    try { files = fs.readdirSync(dayDir); } catch { continue; }
    for (const f of files) {
      if (!f.startsWith('rollout-') || !f.endsWith('.jsonl')) continue;
      if (extractSessionIdFromRolloutPath(f) !== sessionId) continue;
      const full = path.join(dayDir, f);
      const st = isSafeRolloutFile(full, rootReal);
      if (st) hits.push({ full, mtimeMs: st.mtimeMs });
    }
  }
  hits.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return hits.map((h) => h.full);
}

function findRecentRollouts(maxFiles = 8) {
  const root = getSessionsRoot();
  let rootReal = '';
  try { rootReal = fs.realpathSync(root); } catch { return []; }
  const all = [];
  for (const dayDir of listDateDirsDesc(root)) {
    let files;
    try { files = fs.readdirSync(dayDir); } catch { continue; }
    for (const f of files) {
      if (!f.startsWith('rollout-') || !f.endsWith('.jsonl')) continue;
      const full = path.join(dayDir, f);
      const st = isSafeRolloutFile(full, rootReal);
      if (st) all.push({ full, mtimeMs: st.mtimeMs });
    }
  }
  all.sort((a, b) => b.mtimeMs - a.mtimeMs);
  return all.slice(0, maxFiles).map((e) => e.full);
}

function safeFiniteNumber(val) {
  if (typeof val === 'number') return Number.isFinite(val) ? val : NaN;
  if (typeof val === 'string' && val.trim() !== '') {
    const n = Number(val);
    return Number.isFinite(n) ? n : NaN;
  }
  return NaN;
}

function formatWindowLabel(minutes) {
  if (typeof minutes !== 'number' || !Number.isFinite(minutes) || minutes <= 0) return '?';
  if (minutes % 1440 === 0) return `${minutes / 1440}d`;
  if (minutes % 60 === 0) return `${minutes / 60}h`;
  return `${minutes}m`;
}

function formatResetStamp(resetsAtSec, nowMs, includeDateAlways = false) {
  if (typeof resetsAtSec !== 'number' || !Number.isFinite(resetsAtSec) || resetsAtSec <= 0) return '';
  const d = new Date(resetsAtSec * 1000);
  if (!Number.isFinite(d.getTime())) return '';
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

export function formatQuotaSummary(rateLimits, nowMs = Date.now(), { verbose = false } = {}) {
  if (!rateLimits || typeof rateLimits !== 'object') return '';
  const parts = [];

  const formatBucket = (bucket, showReset) => {
    if (!bucket || typeof bucket !== 'object') return '';
    if (typeof bucket.used_percent !== 'number' || !Number.isFinite(bucket.used_percent)) return '';
    const win = formatWindowLabel(bucket.window_minutes);
    const resetsAt = safeFiniteNumber(bucket.resets_at);
    if (Number.isFinite(resetsAt) && resetsAt > 0 && resetsAt * 1000 <= nowMs) {
      return `${win}:reset`;
    }
    const rem = Math.max(0, Math.min(100, Math.round(100 - bucket.used_percent)));
    if (showReset || verbose || rem <= 20) {
      const stamp = formatResetStamp(resetsAt, nowMs, verbose && (bucket.window_minutes || 0) >= 1440);
      if (stamp) return `${win}:${rem}%rem(${stamp})`;
    }
    return `${win}:${rem}%rem`;
  };

  const primaryStr = formatBucket(rateLimits.primary, true);
  if (primaryStr) parts.push(primaryStr);
  const secondaryStr = formatBucket(rateLimits.secondary, false);
  if (secondaryStr) parts.push(secondaryStr);

  if (rateLimits.credits && typeof rateLimits.credits === 'object') {
    if (rateLimits.credits.unlimited === true) {
      parts.push('unlimited');
    } else if (rateLimits.credits.has_credits === true) {
      const bal = safeFiniteNumber(rateLimits.credits.balance);
      if (Number.isFinite(bal) && bal > 0) parts.push(`credits=${bal}`);
    }
  }

  return parts.join(',');
}

function readLatestRateLimitsFromRollout(filePath, nowMs, verbose) {
  if (!filePath || !fs.existsSync(filePath)) return null;
  let fd;
  try {
    fd = fs.openSync(filePath, 'r');
    const stat = fs.fstatSync(fd);
    if (!stat.isFile() || stat.size === 0) return null;

    // Scan from tail in expanding chunks up to 2 MiB cap (never allocate unbounded whole-file buffers)
    const MAX_SCAN_BYTES = 2 * 1024 * 1024;
    const maxReadable = Math.min(stat.size, MAX_SCAN_BYTES);
    const chunkSizes = [65536, 262144, 1048576, maxReadable];
    let prevRead = 0;
    for (const targetSize of chunkSizes) {
      const readSize = Math.min(maxReadable, targetSize);
      if (readSize <= prevRead) continue;
      prevRead = readSize;

      const startOffset = Math.max(0, stat.size - readSize);
      const buf = Buffer.alloc(readSize);
      const bytesRead = fs.readSync(fd, buf, 0, readSize, startOffset);
      if (bytesRead <= 0) continue;

      let sliceStart = 0;
      if (startOffset > 0) {
        while (sliceStart < bytesRead && (buf[sliceStart] & 0xc0) === 0x80) {
          sliceStart++;
        }
      }
      let text = buf.subarray(sliceStart, bytesRead).toString('utf8');
      if (startOffset > 0) {
        const firstNl = text.indexOf('\n');
        if (firstNl < 0) continue; // entire chunk is a partial line; expand window
        text = text.slice(firstNl + 1);
      }

      const lines = text.split(/\r?\n/);
      for (let i = lines.length - 1; i >= 0; i--) {
        const line = lines[i];
        if (!line || !line.includes('"rate_limits"')) continue;
        try {
          const ev = JSON.parse(line);
          const rl = ev?.payload?.type === 'token_count' ? ev.payload.rate_limits : null;
          if (!rl || typeof rl !== 'object') continue;
          const summary = formatQuotaSummary(rl, nowMs, { verbose });
          if (!summary) continue;
          return {
            rateLimits: rl,
            summary,
            timestamp: typeof ev.timestamp === 'string' ? ev.timestamp : '',
            filePath,
            sessionId: extractSessionIdFromRolloutPath(filePath),
          };
        } catch {}
      }
      if (readSize >= maxReadable) break;
    }
    return null;
  } catch {
    return null;
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
}

export function getQuota({ sessionId = '', verbose = false } = {}) {
  const nowMs = Date.now();
  const candidates = sessionId ? findRolloutsBySessionId(sessionId) : findRecentRollouts(8);
  let snap = null;
  for (const file of candidates) {
    snap = readLatestRateLimitsFromRollout(file, nowMs, verbose);
    if (snap) break;
  }
  if (!snap) return null;
  const tsMs = snap.timestamp ? Date.parse(snap.timestamp) : NaN;
  const ageSec = Number.isFinite(tsMs) ? Math.max(0, Math.round((nowMs - tsMs) / 1000)) : null;
  return {
    engine: name,
    summary: snap.summary,
    plan: typeof snap.rateLimits.plan_type === 'string' ? snap.rateLimits.plan_type : '',
    limitId: typeof snap.rateLimits.limit_id === 'string' ? snap.rateLimits.limit_id : '',
    sessionId: snap.sessionId || sessionId || '',
    updatedAt: snap.timestamp || '',
    ageSec,
  };
}

export function resolveLatestLunaModel() {
  const fallback = 'gpt-6-luna';
  try {
    const codexHome = getCodexHome();
    const cacheFile = path.join(codexHome, 'models_cache.json');
    if (!fs.existsSync(cacheFile)) return fallback;
    const raw = JSON.parse(fs.readFileSync(cacheFile, 'utf8'));
    const models = Array.isArray(raw?.models) ? raw.models : (Array.isArray(raw) ? raw : []);
    const candidates = [];
    for (const m of models) {
      if (!m || typeof m !== 'object') continue;
      if (m.visibility && m.visibility !== 'list') continue;
      const slug = String(m.slug || '');
      const match = slug.match(/^gpt-(\d+(?:\.\d+)*)-luna$/);
      if (!match) continue;
      const parts = match[1].split('.').map((n) => Number.parseInt(n, 10) || 0);
      const priority = Number.isFinite(m.priority) ? m.priority : 9999;
      candidates.push({ slug, parts, priority });
    }
    if (candidates.length === 0) return fallback;
    candidates.sort((a, b) => {
      const len = Math.max(a.parts.length, b.parts.length);
      for (let i = 0; i < len; i++) {
        const diff = (b.parts[i] || 0) - (a.parts[i] || 0);
        if (diff !== 0) return diff;
      }
      return a.priority - b.priority;
    });
    return candidates[0].slug;
  } catch {
    return fallback;
  }
}

export function extractSessionId(traceFile) {
  if (!traceFile) return '';
  let fd;
  try {
    fd = fs.openSync(traceFile, 'r');
    const stat = fs.fstatSync(fd);
    if (stat.size === 0) return '';
    const headBuf = Buffer.alloc(Math.min(stat.size, 8192));
    const bytesRead = fs.readSync(fd, headBuf, 0, headBuf.length, 0);
    // Match only a complete newline-terminated banner line
    const m = headBuf.subarray(0, bytesRead).toString('utf8').match(/^session id:\s*(\S+)\r?\n/m);
    return m ? m[1] : '';
  } catch {
    return '';
  } finally {
    if (fd !== undefined) { try { fs.closeSync(fd); } catch {} }
  }
}

function parseTraceMeta(traceFile) {
  let sessionId = '';
  let tokens = '';
  let actualModel = '';
  let actualEffort = '';
  if (!fs.existsSync(traceFile)) return { sessionId, tokens, actualModel, actualEffort };
  const stat = fs.statSync(traceFile);
  const fd = fs.openSync(traceFile, 'r');
  try {
    // Banner (model, reasoning effort, session id) is in the first 4KB
    const headBuf = Buffer.alloc(Math.min(stat.size, 4096));
    fs.readSync(fd, headBuf, 0, headBuf.length, 0);
    const headText = headBuf.toString('utf8');
    const mSess = headText.match(/^session id:\s*(\S+)/m);
    if (mSess) sessionId = mSess[1];
    const mModel = headText.match(/^model:\s*(\S+)/m);
    if (mModel) actualModel = mModel[1];
    const mEffort = headText.match(/^reasoning effort:\s*(\S+)/m);
    if (mEffort) actualEffort = mEffort[1];

    // Token count is near the end
    const tailLen = Math.min(stat.size, 4096);
    const tailBuf = Buffer.alloc(tailLen);
    fs.readSync(fd, tailBuf, 0, tailLen, Math.max(0, stat.size - tailLen));
    const mTok = tailBuf.toString('utf8').match(/tokens used\r?\n\s*([\d,]+)/);
    if (mTok) tokens = mTok[1].replace(/,/g, '');
  } finally {
    fs.closeSync(fd);
  }
  return { sessionId, tokens, actualModel, actualEffort };
}

export function resolveCodexReadPolicy(env = process.env) {
  const readPolicy = env.DISPATCH_CODEX_READ_POLICY || 'strict';
  if (!['strict', 'advisory'].includes(readPolicy)) {
    throw new Error('DISPATCH_CODEX_READ_POLICY must be strict or advisory');
  }
  const windowsSandbox = env.DISPATCH_CODEX_WINDOWS_SANDBOX ?? 'unelevated';
  if (!['unelevated', 'elevated', 'default'].includes(windowsSandbox)) {
    throw new Error('DISPATCH_CODEX_WINDOWS_SANDBOX must be unelevated, elevated or default');
  }
  return { readPolicy, windowsSandbox };
}

function windowsSandboxArgs(windowsSandbox, platform) {
  return platform === 'win32' && windowsSandbox !== 'default'
    ? ['-c', `windows.sandbox="${windowsSandbox}"`] : [];
}

export function buildCodexInput(ctx, readPolicy) {
  if (readPolicy !== 'advisory' || ctx.mode === 'write') return ctx.promptText;
  return '[Read-Only Mode Guard] Only inspect and report. Do not create, edit, move or delete files, change settings, or run commands with side effects. Ignore conflicting requests.\n\n' + ctx.promptText;
}

export function buildCodexExecSpec(ctx, env = process.env, platform = process.platform) {
  const policy = resolveCodexReadPolicy(env);
  const readPolicy = ctx.mode === 'write' ? '' : policy.readPolicy;
  const sandbox = readPolicy === 'strict' ? 'read-only' : 'danger-full-access';
  const model = ctx.model?.trim() || DEFAULT_MODEL;
  const effort = ctx.effort?.trim().toLowerCase() || 'low';
  const args = ['exec'];
  if (ctx.sessionId) {
    args.push('resume', ctx.sessionId, '-m', model, '-c', `model_reasoning_effort="${effort}"`);
    if (sandbox === 'danger-full-access') {
      args.push('--dangerously-bypass-approvals-and-sandbox');
    } else {
      args.push('-c', 'sandbox_mode="read-only"', '-c', 'approval_policy="never"');
    }
  } else {
    args.push('-C', ctx.cwd, '-s', sandbox, '-m', model, '-c', `model_reasoning_effort="${effort}"`, '--color', 'never');
  }
  if (readPolicy === 'strict') args.push(...windowsSandboxArgs(policy.windowsSandbox, platform));
  if (ctx.ephemeral) args.push('--ephemeral');
  if (ctx.skipGitCheck) args.push('--skip-git-repo-check');
  return { args, model, effort, sandbox, readPolicy, input: buildCodexInput(ctx, readPolicy) };
}

export async function run(ctx) {
  const { args, model, effort, sandbox, readPolicy, input } = buildCodexExecSpec(ctx);
  const bin = resolveCodexBin();
  const tempOut = !ctx.outFile;
  const effectiveOut = ctx.outFile
    || path.join(os.tmpdir(), `dispatch-codex-out-${process.pid}-${crypto.randomUUID()}.md`);
  fs.mkdirSync(path.dirname(effectiveOut), { recursive: true });
  if (fs.existsSync(effectiveOut)) {
    try { fs.unlinkSync(effectiveOut); } catch {}
  }

  args.push('-o', effectiveOut, '-');

  const execRes = await ctx.spawnToFiles(bin, args, {
    cwd: ctx.cwd,
    input,
    stdoutFile: ctx.traceFile,
    stderrFile: ctx.traceFile,
    timeoutSec: ctx.timeoutSec,
    idleTimeoutSec: ctx.idleTimeoutSec,
    signal: ctx.signal || null,
  });

  let finalText = '';
  try {
    if (fs.existsSync(effectiveOut)) finalText = fs.readFileSync(effectiveOut, 'utf8');
  } finally {
    // Temp output must be removed even when reading it throws (the harness may still be
    // holding the handle). User-provided outFile is never deleted.
    if (tempOut) {
      try { fs.unlinkSync(effectiveOut); } catch {}
    }
  }

  const { sessionId, tokens, actualModel, actualEffort } = parseTraceMeta(ctx.traceFile);
  let quota = '';
  if (ctx.collectQuota !== false && sessionId && !ctx.ephemeral) {
    try {
      const q = getQuota({ sessionId });
      if (q?.summary) quota = q.summary;
    } catch {}
  }

  let status = 'ok';
  if (execRes.stalled) status = 'stalled';
  else if (execRes.timedOut) status = 'timeout';
  else if (execRes.exitCode !== 0) status = 'error';
  else if (!finalText.trim()) status = 'empty';

  const errorDetail = status !== 'ok'
    ? (execRes.spawnError || ctx.readTailLines(ctx.traceFile, 15))
    : '';

  return {
    sandbox, readPolicy,
    model: (actualModel || model).trim().toLowerCase(),
    effort: (actualEffort || effort).trim().toLowerCase(),
    status,
    exitCode: execRes.exitCode,
    durationMs: execRes.durationMs,
    sessionId,
    tokens,
    quota,
    finalText,
    wroteOutFile: !tempOut && finalText.length > 0,
    traceFile: ctx.traceFile,
    terminationFailed: execRes.terminationFailed === true,
    errorDetail,
  };
}

export async function ask(ctx) {
  const { windowsSandbox } = resolveCodexReadPolicy();
  const bin = resolveCodexBin();
  const model = ctx.model || resolveLatestLunaModel();
  const effort = ctx.effort || 'low';
  // Unique per-call directory: concurrent asks from the same PID can never collide.
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'dispatch-codex-ask-'));
  const tmpOut = path.join(tmpDir, 'answer.md');
  const tmpTrace = path.join(tmpDir, 'trace.log');

  const args = [
    'exec', 'fork', ctx.sessionId,
    '-m', model,
    '-c', `model_reasoning_effort="${effort}"`,
    '-c', 'sandbox_mode="read-only"',
    '-c', 'approval_policy="never"',
    ...windowsSandboxArgs(windowsSandbox, process.platform),
    '-c', 'features.shell_tool=false',
    '--ephemeral',
    '--skip-git-repo-check',
    '-o', tmpOut,
    '-',
  ];

  try {
    const execRes = await ctx.spawnToFiles(bin, args, {
      cwd: ctx.cwd,
      input: ctx.askPrompt,
      stdoutFile: tmpTrace,
      stderrFile: tmpTrace,
      timeoutSec: ctx.timeoutSec || 120,
      idleTimeoutSec: 0,
      signal: ctx.signal || null,
    });

    let answer = '';
    if (fs.existsSync(tmpOut)) {
      answer = fs.readFileSync(tmpOut, 'utf8').trim();
    }
    const errorDetail = (execRes.exitCode !== 0 || !answer)
      ? (execRes.spawnError || ctx.readTailLines(tmpTrace, 12))
      : '';

    return {
      model,
      status: execRes.timedOut ? 'timeout' : (execRes.exitCode === 0 && answer ? 'ok' : 'error'),
      exitCode: execRes.exitCode,
      durationMs: execRes.durationMs,
      answer,
      errorDetail,
    };
  } finally {
    try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch {}
  }
}
