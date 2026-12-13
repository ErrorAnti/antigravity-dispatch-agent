// dispatch-lib/dispatch.mjs — Unified modular dispatcher for external agent harnesses.
// To add a new harness, drop `<name>.mjs` into `dispatch-lib/engines/` exporting `{ name, run(ctx) }`.
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { spawn, spawnSync } from 'node:child_process';
import {
  checkProcessIdentity,
  enrichRunPulse,
  formatRunsSummary,
  generateRunId,
  getProcessCreationTime,
  getWorkerCreationTimes,
  isPidAliveFast,
  isTerminalStatus,
  listRuns,
  pruneOldRuns,
  readGroup,
  readRun,
  registerRun,
  resolveScope,
  sanitizeEngineName,
  sanitizeRunId,
  updateRun,
  updateRunCas,
} from './runs.mjs';

const INLINE_MAX_CHARS = 2000;
const INLINE_MAX_LINES = 40;
const PREVIEW_MAX_LINES = 15;
const PREVIEW_MAX_CHARS = 1500;

const RESULT_GUIDANCE = [
  '',
  '---',
  '[Delivery Note] The parent agent only receives your final response, not intermediate tool outputs or reasoning. Be concise: include key conclusions, modified file paths, verification evidence, and unresolved issues. Omit step-by-step narration.',
].join('\n');

export function killProcessTree(pid) {
  const outcome = { requested: false, terminated: false, exitCode: null, error: '' };
  if (!Number.isFinite(pid) || pid <= 0) {
    outcome.error = 'invalid pid';
    return outcome;
  }
  outcome.requested = true;
  if (process.platform === 'win32') {
    const res = spawnSync('taskkill', ['/PID', String(pid), '/T', '/F'], {
      stdio: 'ignore',
      windowsHide: true,
      timeout: 5000,
    });
    if (res.error) outcome.error = String(res.error.message || res.error);
    outcome.exitCode = Number.isFinite(res.status) ? res.status : null;
    outcome.terminated = !isPidAliveFast(pid);
    return outcome;
  }
  try {
    process.kill(pid, 'SIGKILL');
  } catch (err) {
    outcome.error = String(err?.message || err);
  }
  outcome.terminated = !isPidAliveFast(pid);
  return outcome;
}

// Non-blocking variant: `taskkill` runs as a child process, so aborting many hung asks in
// parallel never blocks the Node.js event loop (deadline timers stay on schedule).
export function killProcessTreeAsync(pid, { timeoutMs = 5000 } = {}) {
  return new Promise((resolve) => {
    const outcome = { requested: false, terminated: false, exitCode: null, error: '' };
    if (!Number.isFinite(pid) || pid <= 0) {
      outcome.error = 'invalid pid';
      resolve(outcome);
      return;
    }
    outcome.requested = true;
    if (process.platform !== 'win32') {
      try {
        process.kill(pid, 'SIGKILL');
      } catch (err) {
        outcome.error = String(err?.message || err);
      }
      outcome.terminated = !isPidAliveFast(pid);
      resolve(outcome);
      return;
    }

    let child = null;
    let settled = false;
    let timer = null;
    const done = (code, errorText = '') => {
      if (settled) return;
      settled = true;
      if (timer) clearTimeout(timer);
      if (errorText) outcome.error = errorText;
      outcome.exitCode = Number.isFinite(code) ? code : null;
      outcome.terminated = !isPidAliveFast(pid);
      resolve(outcome);
    };

    timer = setTimeout(() => {
      try { child?.kill(); } catch {}
      done(null, 'taskkill timed out');
    }, Math.max(500, timeoutMs));
    timer.unref?.();

    try {
      child = spawn('taskkill', ['/PID', String(pid), '/T', '/F'], {
        stdio: 'ignore',
        windowsHide: true,
      });
    } catch (err) {
      done(null, String(err?.message || err));
      return;
    }
    child.once('error', (err) => done(null, String(err?.message || err)));
    child.once('close', (code) => done(code));
  });
}

export function spawnToFiles(bin, args, { cwd, input, stdoutFile, stderrFile, timeoutSec = 0, idleTimeoutSec = 0, env, onSpawn, onHeartbeat, signal = null }) {
  return new Promise((resolve) => {
    fs.mkdirSync(path.dirname(stdoutFile), { recursive: true });
    const outFd = fs.openSync(stdoutFile, 'w');
    const sameErr = !stderrFile || path.resolve(stderrFile) === path.resolve(stdoutFile);
    let errFd = outFd;
    if (!sameErr) {
      try {
        fs.mkdirSync(path.dirname(stderrFile), { recursive: true });
        errFd = fs.openSync(stderrFile, 'w');
      } catch (err) {
        try { fs.closeSync(outFd); } catch {}
        throw err;
      }
    }

    const startedAt = Date.now();
    let abortReason = ''; // 'timeout' | 'stalled' | 'aborted' (first trigger wins)
    let settled = false;
    let lastBytes = 0;
    let lastActivityAt = startedAt;
    let killGraceTimer = null;

    const child = spawn(bin, args, {
      cwd,
      env: env || process.env,
      stdio: ['pipe', outFd, errFd],
      windowsHide: true,
    });
    if (onSpawn && Number.isFinite(child.pid)) {
      try { onSpawn(child.pid); } catch {}
    }

    const cleanupAbortListener = () => {
      if (!signal || typeof signal.removeEventListener !== 'function') return;
      try { signal.removeEventListener('abort', onAbort); } catch {}
    };

    const finish = (code, spawnError = null) => {
      if (settled) return;
      settled = true;
      if (totalTimer) clearTimeout(totalTimer);
      if (monitorInterval) clearInterval(monitorInterval);
      if (killGraceTimer) clearTimeout(killGraceTimer);
      cleanupAbortListener();
      try { fs.closeSync(outFd); } catch {}
      if (!sameErr) { try { fs.closeSync(errFd); } catch {} }
      // Abort/timeout cannot be proven successful just because we stopped waiting: the
      // harness may have survived the kill. Callers must keep its paths reserved then.
      const terminationFailed = Boolean(abortReason) && isPidAliveFast(child.pid);
      resolve({
        exitCode: abortReason ? 124 : (code ?? (spawnError ? 127 : 1)),
        timedOut: abortReason === 'timeout',
        stalled: abortReason === 'stalled',
        aborted: abortReason === 'aborted',
        terminationFailed,
        durationMs: Date.now() - startedAt,
        spawnError: spawnError ? String(spawnError.message || spawnError) : null,
      });
    };

    const triggerAbort = (reason) => {
      if (settled || abortReason) return;
      abortReason = reason;
      if (totalTimer) clearTimeout(totalTimer);
      if (monitorInterval) clearInterval(monitorInterval);
      // Async kill: never block the event loop between concurrent aborts.
      void killProcessTreeAsync(child.pid);
      killGraceTimer = setTimeout(() => finish(124, `process did not exit after ${reason} kill`), 5000);
    };

    function onAbort() {
      triggerAbort('aborted');
    }

    const totalTimer = timeoutSec > 0
      ? setTimeout(() => triggerAbort('timeout'), timeoutSec * 1000)
      : null;

    // Lightweight monitor via fstat (supports optional idleTimeoutSec + live session/activity heartbeat)
    const needMonitor = idleTimeoutSec > 0 || typeof onHeartbeat === 'function';
    const pollMs = idleTimeoutSec > 0
      ? Math.min(2000, Math.max(500, Math.floor((idleTimeoutSec * 1000) / 4)))
      : 1500;
    const monitorInterval = needMonitor
      ? setInterval(() => {
          if (settled || abortReason) return;
          try {
            const s1 = fs.fstatSync(outFd).size;
            const s2 = sameErr ? 0 : fs.fstatSync(errFd).size;
            const totalBytes = s1 + s2;
            const grew = totalBytes > lastBytes;
            if (grew) {
              lastBytes = totalBytes;
              lastActivityAt = Date.now();
            }
            if (typeof onHeartbeat === 'function') {
              try { onHeartbeat({ totalBytes, grew, lastActivityAt, stdoutFile }); } catch {}
            }
            if (idleTimeoutSec > 0 && !grew && Date.now() - lastActivityAt >= idleTimeoutSec * 1000) {
              triggerAbort('stalled');
            }
          } catch {}
        }, pollMs)
      : null;

    child.on('error', (err) => finish(127, err));
    child.on('close', (code) => finish(code));

    if (signal) {
      if (signal.aborted) triggerAbort('aborted');
      else if (typeof signal.addEventListener === 'function') signal.addEventListener('abort', onAbort, { once: true });
    }

    if (child.stdin) {
      child.stdin.on('error', () => {});
      if (input) child.stdin.write(input, 'utf8');
      child.stdin.end();
    }
  });
}

export function readTailLines(filePath, maxLines = 15) {
  if (!filePath || !fs.existsSync(filePath)) return '';
  const stat = fs.statSync(filePath);
  const readSize = Math.min(stat.size, 16384);
  const buf = Buffer.alloc(readSize);
  const fd = fs.openSync(filePath, 'r');
  try {
    fs.readSync(fd, buf, 0, readSize, Math.max(0, stat.size - readSize));
  } finally {
    fs.closeSync(fd);
  }
  return buf.toString('utf8').split(/\r?\n/).filter((l) => l.trim()).slice(-maxLines).join('\n');
}

export function classifyError({ status, exitCode, errorDetail = '', stopReason = '' }) {
  if (status === 'ok') return { errorKind: '', errorHint: '' };
  if (status === 'stalled') {
    return { errorKind: 'stalled', errorHint: 'killed after idle timeout with 0 bytes new output' };
  }
  if (status === 'timeout') {
    return { errorKind: 'timeout', errorHint: 'killed after exceeding total timeout' };
  }

  const hay = `${stopReason}\n${errorDetail}`;
  const rules = [
    { kind: 'model_unavailable', re: /model unavailable|model[_ ]not[_ ]found|unknown model|does not exist.*model/i },
    { kind: 'quota_exhausted', re: /\b429\b|rate[_ ]?limit|too many requests|insufficient_quota|usage limit|quota.*exceeded|resource_exhausted|retry-after/i },
    { kind: 'auth_failed', re: /\b401\b|\b403\b|unauthorized|invalid[_ ]api[_ ]key|not logged in|authentication failed|token expired|login required/i },
    { kind: 'policy_refusal', re: /content[_ ]?filter|content[_ ]?policy|safety[_ ]?system|moderation|\brefusal\b|policy violation/i },
    { kind: 'network_error', re: /econnreset|etimedout|enotfound|econnrefused|fetch failed|socket hang up|network error|tls|certificate|proxy.*error/i },
  ];

  // Upstream errors with explicit stderr/trace are passed through raw; only tag errorKind without translating.
  for (const r of rules) {
    if (r.re.test(hay)) return { errorKind: r.kind, errorHint: '' };
  }

  if (status === 'empty') {
    return { errorKind: 'empty_output', errorHint: 'process exited 0 without non-empty final assistant text' };
  }
  if (status.startsWith('ended:')) {
    return { errorKind: 'incomplete_turn', errorHint: `ended with stopReason=${status.slice(6)}` };
  }
  return { errorKind: 'process_crash', errorHint: '' };
}

// ---------------------------------------------------------------- network retry
// Transport-level self-healing only: a `network_error` (ECONNRESET / fetch failed / TLS ...)
// is retried with exponential backoff, resuming the SAME engine session so completed writes
// are never redone. Semantic failures (quota / auth / policy / model / timeout / stall /
// empty output / crash / cancel) are never retried here.

export const NETWORK_RESUME_PROMPT = 'Network connection was interrupted. Continue from where you left off without redoing already completed work.';

export function defaultMaxNetworkRetries(engine) {
  return String(engine || '').toLowerCase() === 'opencode' ? 50 : 0;
}

// `raw` < 0 / not an integer means "use the engine default".
export function resolveMaxNetworkRetries(engine, raw) {
  const v = typeof raw === 'number' ? raw : Number(raw);
  if (Number.isInteger(v) && v >= 0) return v;
  return defaultMaxNetworkRetries(engine);
}

// retryIndex = retries already performed (0-based): 2s, 4s, 8s, 16s, 30s, 30s, ...
export function networkRetryDelayMs(retryIndex) {
  const idx = Number.isFinite(retryIndex) ? Math.max(0, Math.floor(retryIndex)) : 0;
  return Math.min(30000, 2000 * Math.pow(2, Math.min(idx, 4)));
}

export function buildNetworkResumePrompt(noGuidance = false) {
  return noGuidance ? NETWORK_RESUME_PROMPT : `${NETWORK_RESUME_PROMPT}${RESULT_GUIDANCE}\n`;
}

// Preserve the last harness PID for cancellation diagnostics while transferring
// path ownership back to the supervisor for parsing, output and retry backoff.
function recordHarnessExit(runId, scope, outcome) {
  if (!outcome.terminationFailed) {
    try { updateRun(runId, { childExited: true }, scope); } catch {}
  }
  return outcome;
}

function runIsCancelled(runId, scope, group, rec = readRun(runId, scope)) {
  return rec?.status === 'cancelled' || rec?.status === 'cancel_requested'
    || (Boolean(group) && readGroup(group, scope)?.cancelRequested === true);
}

// Sleep between attempts while polling the registry: `dispatch-ctl cancel` must abort the
// backoff immediately instead of waiting for the full delay. Do not unref the timer — the
// awaited promise can be the only pending handle of this process.
async function waitForRetryOrCancel({ runId, scope, group, delayMs, pollMs = 500 }) {
  const deadline = Date.now() + Math.max(0, delayMs);
  for (;;) {
    if (runIsCancelled(runId, scope, group)) return false;
    const remaining = deadline - Date.now();
    if (remaining <= 0) break;
    await new Promise((resolve) => setTimeout(resolve, Math.min(pollMs, remaining)));
  }
  return true;
}

// Shared attempt loop for BOTH `dispatch.mjs` CLI mode and `--worker` batch mode.
// `runOnce` receives { attempt, resume, sessionId, promptText } and must return the engine
// result. The trace file keeps pointing at the latest attempt (`spawnToFiles` opens 'w'),
// so `extractSessionId` / `readSafeTraceTail` never see stale interleaved output.
export async function runEngineWithNetworkRetries({
  engine,
  runId,
  scope,
  group = '',
  maxRetries,
  promptText,
  sessionId = '',
  noGuidance = false,
  runOnce,
  getLiveSessionId = () => '',
  setLiveSessionId = () => {},
  onRetry = null,
}) {
  const limit = resolveMaxNetworkRetries(engine, maxRetries);
  let attempt = 0;
  let networkRetries = 0;
  let totalDurationMs = 0;
  let activeSessionId = sessionId || '';
  let lastResult = null;

  for (;;) {
    const resume = attempt > 0 && Boolean(activeSessionId);
    const attemptPromptText = resume ? buildNetworkResumePrompt(noGuidance) : promptText;
    const result = await runOnce({
      attempt,
      resume,
      sessionId: activeSessionId,
      promptText: attemptPromptText,
    });
    lastResult = result && typeof result === 'object' ? result : {};
    totalDurationMs += Number.isFinite(lastResult.durationMs) ? lastResult.durationMs : 0;

    const producedSessionId = String(lastResult.sessionId || getLiveSessionId() || activeSessionId || '');
    if (producedSessionId && producedSessionId !== activeSessionId) {
      activeSessionId = producedSessionId;
      setLiveSessionId(producedSessionId);
    }

    const status = typeof lastResult.status === 'string' && lastResult.status ? lastResult.status : 'error';
    if (runIsCancelled(runId, scope, group) || lastResult.terminationFailed
        || lastResult.timedOut || lastResult.stalled || lastResult.aborted
        || ['ok', 'timeout', 'stalled', 'cancelled', 'cancel_requested', 'termination_failed',
          'quota_exhausted', 'auth_failed', 'policy_refusal', 'model_unavailable'].includes(status)) break;
    if (lastResult.finalText?.trim() && (!lastResult.stopReason || lastResult.stopReason === 'stop')) break;

    const errorKind = lastResult.errorKind || classifyError({
      status,
      exitCode: lastResult.exitCode,
      errorDetail: lastResult.errorDetail || '',
      stopReason: lastResult.stopReason || '',
    }).errorKind;
    if (errorKind !== 'network_error') break;
    if (attempt >= limit) break;

    const delayMs = networkRetryDelayMs(attempt);
    if (typeof onRetry === 'function') {
      try {
        await onRetry({ attempt: attempt + 1, errorKind, delayMs, sessionId: activeSessionId, result: lastResult });
      } catch {}
    }
    const proceed = await waitForRetryOrCancel({ runId, scope, group, delayMs });
    if (!proceed || runIsCancelled(runId, scope, group)) break;
    attempt += 1;
    networkRetries += 1;
  }

  return {
    result: lastResult,
    totalDurationMs,
    networkRetries,
    sessionId: activeSessionId,
    attempts: attempt + 1,
  };
}

function parseCliArgs(argv) {
  const opts = {
    engine: '',
    promptFile: '',
    cwd: process.cwd(),
    mode: 'read',
    model: '',
    effort: '',
    sessionId: '',
    continueFrom: '',
    runId: '',
    label: '',
    scope: '',
    outFile: '',
    traceFile: '',
    timeoutSec: 0,
    idleTimeoutSec: 0,
    maxNetworkRetries: -1,
    ephemeral: false,
    skipGitCheck: false,
    quiet: false,
    noGuidance: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i] ?? '';
    switch (a) {
      case '--engine': opts.engine = next().toLowerCase(); break;
      case '--prompt-file': opts.promptFile = next(); break;
      case '--cwd': opts.cwd = next(); break;
      case '--mode': opts.mode = next().toLowerCase(); break;
      case '--model': opts.model = next(); break;
      case '--effort': opts.effort = next(); break;
      case '--session-id': opts.sessionId = next(); break;
      case '--continue-from': opts.continueFrom = next(); break;
      case '--run-id': opts.runId = next(); break;
      case '--label': opts.label = next(); break;
      case '--scope': opts.scope = next(); break;
      case '--out-file': opts.outFile = next(); break;
      case '--trace-file': opts.traceFile = next(); break;
      case '--timeout-sec': {
        const v = Number(next());
        opts.timeoutSec = Number.isFinite(v) && v >= 0 ? v : 0;
        break;
      }
      case '--idle-timeout-sec': {
        const v = Number(next());
        opts.idleTimeoutSec = Number.isFinite(v) && v >= 0 ? v : 0;
        break;
      }
      case '--max-network-retries': {
        const raw = next();
        const v = String(raw).trim() === '' ? NaN : Number(raw);
        opts.maxNetworkRetries = Number.isInteger(v) && v >= -1 ? v : -1;
        break;
      }
      case '--ephemeral': opts.ephemeral = true; break;
      case '--skip-git-check': opts.skipGitCheck = true; break;
      case '--quiet': opts.quiet = true; break;
      case '--no-guidance': opts.noGuidance = true; break;
      default: break;
    }
  }
  return opts;
}

function defaultTracePath(engine, outFile, ext) {
  if (outFile) {
    // Backward-compatible single-task naming; batch callers must allocate unique trace paths
    // and checkPathConflicts rejects cross-type collisions (x.md / x.txt -> same trace base).
    const base = outFile.replace(/\.[^.\\/]+$/, '');
    return `${base}.trace.${ext}`;
  }
  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const rand = crypto.randomBytes(4).toString('hex');
  return path.join(os.tmpdir(), `dispatch-${engine}-${stamp}-${process.pid}-${rand}.trace.${ext}`);
}

export { defaultTracePath };

function enginesDir() {
  return path.join(path.dirname(fileURLToPath(import.meta.url)), 'engines');
}

function availableEngines() {
  const dir = enginesDir();
  if (!fs.existsSync(dir)) return [];
  return fs.readdirSync(dir).filter((f) => f.endsWith('.mjs')).map((f) => f.slice(0, -4));
}

async function loadEngineModule(engineName) {
  const engineFile = path.join(enginesDir(), `${engineName}.mjs`);
  if (!fs.existsSync(engineFile)) {
    const err = new Error(`Unknown engine "${engineName}". Available engines: ${availableEngines().join(', ') || '(none)'}`);
    err.code = 'ENGINE_NOT_FOUND';
    throw err;
  }
  return import(pathToFileURL(engineFile).href);
}

function buildTextPreview(text, { maxLines = PREVIEW_MAX_LINES, maxChars = PREVIEW_MAX_CHARS } = {}) {
  const trimmed = String(text || '').trim();
  const lines = trimmed ? trimmed.split(/\r?\n/) : [];
  let preview = lines.slice(0, Math.max(1, maxLines)).join('\n');
  if (preview.length > maxChars) preview = `${preview.slice(0, Math.max(0, maxChars - 3))}...`;
  return { text: preview, chars: trimmed.length, lines: lines.length };
}

// Bounded, self-contained inline body shipped over IPC together with the full-length
// counters. Batch aggregation must render from this snapshot instead of re-reading the
// (mutable, reusable) outFile later.
export function buildInlineBody(text, { maxLines = INLINE_MAX_LINES, maxChars = INLINE_MAX_CHARS } = {}) {
  const raw = String(text ?? '').replace(/\r\n/g, '\n');
  const lines = raw ? raw.split('\n') : [];
  const totalLines = raw ? lines.length : 0;
  const kept = [];
  let used = 0;
  let truncated = false;
  for (const line of lines) {
    if (kept.length >= maxLines) { truncated = true; break; }
    const add = (kept.length === 0 ? 0 : 1) + line.length;
    if (used + add > maxChars) {
      if (kept.length === 0 && maxChars > 8) {
        kept.push(`${line.slice(0, Math.max(0, maxChars - 3))}...`);
      }
      truncated = true;
      break;
    }
    kept.push(line);
    used += add;
  }
  if (kept.length < lines.length) truncated = true;
  return { text: kept.join('\n'), chars: raw.length, lines: totalLines, truncated };
}

async function main() {
  const argv = process.argv.slice(2);
  if (argv.includes('--worker')) {
    await workerMain();
    return;
  }

  const opts = parseCliArgs(argv);
  if (!opts.engine) {
    console.error('Error: --engine is required.');
    process.exit(2);
  }
  try {
    opts.engine = sanitizeEngineName(opts.engine);
  } catch (err) {
    console.error(`Error: ${err.message}`);
    process.exit(2);
  }
  if (!opts.promptFile || !fs.existsSync(opts.promptFile)) {
    console.error(`Error: PromptFile not found: ${opts.promptFile}`);
    process.exit(2);
  }
  if (!fs.existsSync(opts.cwd)) {
    console.error(`Error: Cwd not found: ${opts.cwd}`);
    process.exit(2);
  }

  let engineMod;
  try {
    engineMod = await loadEngineModule(opts.engine);
  } catch (err) {
    console.error(`Error: ${err.message}`);
    process.exit(2);
  }

  const rawPrompt = fs.readFileSync(opts.promptFile, 'utf8');
  const promptText = opts.noGuidance ? rawPrompt : `${rawPrompt.trimEnd()}${RESULT_GUIDANCE}\n`;

  opts.promptFile = path.resolve(opts.promptFile);
  opts.cwd = path.resolve(opts.cwd);
  const traceExt = engineMod.traceExt || 'log';
  const outFile = opts.outFile ? path.resolve(opts.outFile) : '';
  const traceFile = opts.traceFile ? path.resolve(opts.traceFile) : defaultTracePath(opts.engine, outFile, traceExt);
  const stderrFile = typeof engineMod.deriveStderrPath === 'function'
    ? engineMod.deriveStderrPath(traceFile)
    : '';

  let scope;
  try {
    scope = resolveScope(opts.scope);
  } catch (err) {
    console.error(`Error: ${err.message}`);
    process.exit(2);
  }

  if (opts.continueFrom) {
    let prevId;
    try {
      prevId = sanitizeRunId(opts.continueFrom);
    } catch (err) {
      console.error(`Error: ${err.message}`);
      process.exit(2);
    }
    const prevRun = readRun(prevId, scope);
    if (!prevRun) {
      console.error(`Error: ContinueFrom RunId not found in scope "${scope}": ${prevId}`);
      console.error(formatRunsSummary(listRuns({ scope }), { runningOnly: false, limit: 10 }));
      process.exit(2);
    }
    const prevPulse = enrichRunPulse(prevRun);
    if (prevPulse.alive) {
      console.error(`Error: Cannot continue from still-running RunId "${prevId}" (use dispatch-ctl ask for read-only questions).`);
      process.exit(2);
    }
    if (prevRun.engine !== opts.engine) {
      console.error(`Error: Engine mismatch for ContinueFrom "${prevId}" (expected "${prevRun.engine}", got "${opts.engine}").`);
      process.exit(2);
    }
    if (!prevRun.sessionId) {
      console.error(`Error: RunId "${prevId}" has no persisted sessionId to continue from.`);
      process.exit(2);
    }
    if (!opts.sessionId) opts.sessionId = prevRun.sessionId;
    if (!opts.label && prevRun.label) opts.label = prevRun.label;
  }

  const autoHint = opts.continueFrom || path.basename(opts.promptFile, path.extname(opts.promptFile));
  const isAutoRunId = !opts.runId;
  let runId;
  try {
    runId = opts.runId ? sanitizeRunId(opts.runId) : generateRunId(opts.engine, autoHint);
  } catch (err) {
    console.error(`Error: ${err.message}`);
    process.exit(2);
  }
  const label = opts.label ? opts.label.trim().slice(0, 80) : '';

  try { pruneOldRuns(); } catch {}
  const startedAtMs = Date.now();
  const baseRecord = {
    scope,
    label,
    engine: opts.engine,
    model: opts.model || 'default',
    mode: opts.mode,
    cwd: opts.cwd,
    promptFile: opts.promptFile,
    outFile,
    traceFile,
    stderrFile,
    sessionId: opts.sessionId || '',
    supervisorPid: process.pid,
    supervisorCreationTime: getProcessCreationTime(process.pid),
    childPid: 0,
    childCreationTime: '',
    status: 'running',
    startedAtMs,
    lastActivityAtMs: startedAtMs,
    traceBytes: 0,
  };
  let registered = false;
  for (let attempt = 0; attempt < (isAutoRunId ? 5 : 1); attempt++) {
    try {
      registerRun({ ...baseRecord, runId }, { continuing: Boolean(opts.continueFrom) });
      registered = true;
      break;
    } catch (err) {
      if (isAutoRunId && err?.code === 'RUN_ID_EXISTS' && attempt < 4) {
        runId = generateRunId(opts.engine, autoHint);
        continue;
      }
      console.error(`Error: ${err.message}`);
      process.exit(2);
    }
  }
  if (!registered) {
    console.error('Error: Failed to allocate a unique RunId.');
    process.exit(2);
  }

  let liveSessionId = opts.sessionId || '';
  let lastRunPatchAt = startedAtMs;
  const wrappedSpawnToFiles = (bin, args, spawnOpts) => spawnToFiles(bin, args, {
    ...spawnOpts,
    onSpawn: (childPid) => {
      try {
        const childCreationTime = getProcessCreationTime(childPid);
        updateRun(runId, { childPid, childCreationTime, childExited: false }, scope);
      } catch {}
    },
    onHeartbeat: ({ totalBytes, grew, lastActivityAt }) => {
      let foundSession = '';
      if (!liveSessionId && typeof engineMod.extractSessionId === 'function') {
        try { foundSession = engineMod.extractSessionId(traceFile) || ''; } catch {}
        if (foundSession) liveSessionId = foundSession;
      }
      const now = Date.now();
      if (foundSession || (grew && now - lastRunPatchAt >= 2000)) {
        lastRunPatchAt = now;
        try {
          updateRun(runId, {
            ...(foundSession ? { sessionId: foundSession } : {}),
            lastActivityAtMs: lastActivityAt,
            traceBytes: totalBytes,
          }, scope);
        } catch {}
      }
    },
  }).then((outcome) => recordHarnessExit(runId, scope, outcome));

  try {
    const retryOutcome = await runEngineWithNetworkRetries({
      engine: opts.engine,
      runId,
      scope,
      maxRetries: resolveMaxNetworkRetries(opts.engine, opts.maxNetworkRetries),
      promptText,
      sessionId: opts.sessionId || '',
      noGuidance: opts.noGuidance,
      runOnce: ({ sessionId: attemptSessionId, promptText: attemptPromptText }) => engineMod.run({
        ...opts,
        runId,
        label,
        promptText: attemptPromptText,
        sessionId: attemptSessionId,
        outFile,
        traceFile,
        spawnToFiles: wrappedSpawnToFiles,
        readTailLines,
      }),
      getLiveSessionId: () => liveSessionId,
      setLiveSessionId: (id) => { liveSessionId = id; },
      onRetry: ({ sessionId: retrySessionId }) => {
        // Keep `pulse` / `check` from calling the run stale while we sleep in backoff.
        try {
          updateRun(runId, {
            lastActivityAtMs: Date.now(),
            ...(retrySessionId ? { sessionId: retrySessionId } : {}),
          }, scope);
        } catch {}
      },
    });
    const result = retryOutcome.result;
    const networkRetries = retryOutcome.networkRetries;
    const totalDurationMs = retryOutcome.totalDurationMs > 0 ? retryOutcome.totalDurationMs : (result.durationMs || 0);

    const trimmedFinal = (result.finalText || '').trim();
    const finalLines = trimmedFinal ? trimmedFinal.split(/\r?\n/) : [];
    const shouldTruncate = !opts.quiet && trimmedFinal.length > 0 && (trimmedFinal.length > INLINE_MAX_CHARS || finalLines.length > INLINE_MAX_LINES);

    let effectiveOutFile = outFile;
    if ((shouldTruncate || (opts.quiet && trimmedFinal.length > 0)) && !effectiveOutFile) {
      const stamp = new Date().toISOString().replace(/[:.]/g, '-');
      const rand = crypto.randomBytes(4).toString('hex');
      effectiveOutFile = path.join(os.tmpdir(), `dispatch-${opts.engine}-${stamp}-${process.pid}-${rand}.out.md`);
    }

    let outputFailed = false;
    if (effectiveOutFile && typeof result.finalText === 'string' && result.finalText.length > 0 && (!result.wroteOutFile || effectiveOutFile !== outFile)) {
      try {
        fs.mkdirSync(path.dirname(effectiveOutFile), { recursive: true });
        fs.writeFileSync(effectiveOutFile, result.finalText, 'utf8');
      } catch (err) {
        console.error(`[dispatch] warning: cannot write ${effectiveOutFile} (${err.code || err.message}), printing full response`);
        effectiveOutFile = '';
        outputFailed = true;
      }
    }

    const latestRec = readRun(runId, scope);
    const wasCancelled = latestRec?.status === 'cancelled' || latestRec?.status === 'cancel_requested';
    const abortLike = wasCancelled
      || result.timedOut === true || result.stalled === true
      || result.status === 'timeout' || result.status === 'stalled';
    const leftoverChild = abortLike && Number(latestRec?.childPid) > 0 && isPidAliveFast(latestRec.childPid);
    const terminationFailed = result.terminationFailed === true || leftoverChild;
    const effectiveStatus = terminationFailed ? 'error' : (wasCancelled ? 'cancelled' : result.status);

    const { errorKind, errorHint } = wasCancelled
      ? { errorKind: 'cancelled', errorHint: 'cancelled by dispatch-ctl' }
      : classifyError({
          status: effectiveStatus,
          exitCode: result.exitCode,
          errorDetail: result.errorDetail || '',
          stopReason: result.stopReason || '',
        });
    const finalErrorKind = terminationFailed ? 'termination_failed' : (errorKind || '');
    const finalErrorHint = terminationFailed
      ? 'harness process is still alive after kill request; its output paths stay reserved'
      : errorHint;

    const finalSessionId = result.sessionId || liveSessionId || '';
    const finalExit = effectiveStatus === 'ok' ? 0 : ((wasCancelled && !terminationFailed) ? 130 : (result.exitCode || 1));
    try {
      updateRun(runId, {
        status: effectiveStatus,
        errorKind: finalErrorKind,
        exitCode: finalExit,
        model: result.model || opts.model || 'default',
        sessionId: finalSessionId,
        ...(result.quota ? { quota: result.quota } : {}),
        outFile: effectiveOutFile,
        ...(networkRetries > 0 ? { networkRetries } : {}),
        ...(terminationFailed ? { terminationFailed: true } : {}),
        endedAtMs: Date.now(),
      }, scope, terminationFailed ? { allowTerminalOverwrite: true } : {});
    } catch {}

    const inlineMode = outputFailed ? 'full' : opts.quiet ? 'none' : (shouldTruncate ? 'truncated' : (trimmedFinal ? 'full' : 'empty'));
    const meta = [
      `run=${runId}`,
      ...(label ? [`label="${label}"`] : []),
      `engine=${opts.engine}`,
      `model=${result.model || opts.model || 'default'}`,
      `status=${effectiveStatus}`,
      ...(finalErrorKind ? [`errorKind=${finalErrorKind}`] : []),
      `exit=${finalExit}`,
      `duration=${(totalDurationMs / 1000).toFixed(1)}s`,
      ...(networkRetries > 0 ? [`retries=${networkRetries}`] : []),
      `inline=${inlineMode}`,
    ];
    if (finalSessionId) meta.push(`session=${finalSessionId}`);
    if (Number.isFinite(result.toolCalls)) meta.push(`tools=${result.toolCalls}`);
    if (result.tokens) meta.push(`tokens=${result.tokens}`);
    if (result.quota) meta.push(`quota=${result.quota}`);
    if (effectiveOutFile) meta.push(`out=${effectiveOutFile}`);
    meta.push(`trace=${result.traceFile || traceFile}`);

    process.stdout.write(`[dispatch] ${meta.join(' | ')}\n`);
    if (finalErrorHint) {
      process.stdout.write(`[error-hint] ${finalErrorHint}\n`);
    }

    if (outputFailed) {
      process.stdout.write(`\n${result.finalText}\n`);
    } else if (!opts.quiet) {
      if (trimmedFinal) {
        if (shouldTruncate) {
          const preview = buildTextPreview(finalLines.join('\n'));
          process.stdout.write(`\n${preview.text}\n\n[truncated: ${trimmedFinal.length} chars / ${finalLines.length} lines; read full output from ${effectiveOutFile}]\n`);
        } else {
          process.stdout.write(`\n${trimmedFinal}\n`);
        }
      } else if (result.errorDetail && !wasCancelled) {
        process.stdout.write(`\n[error-tail]\n${result.errorDetail}\n`);
      }
    } else if (finalExit !== 0 && result.errorDetail && !wasCancelled) {
      process.stdout.write(`[error-tail]\n${result.errorDetail}\n`);
    }

    process.exitCode = finalExit;
  } catch (err) {
    const endedAtMs = Date.now();
    try {
      const childPid = readRun(runId, scope)?.childPid;
      updateRun(runId, {
        status: 'error', errorKind: 'process_crash', exitCode: 1, endedAtMs,
        ...(isPidAliveFast(childPid) ? { terminationFailed: true } : {}),
      }, scope, { ifStartedAtMs: startedAtMs });
    } catch (registryError) {
      console.error(`[dispatch] warning: failed to finalize ${runId}: ${registryError.message}`);
    }
    const duration = ((endedAtMs - startedAtMs) / 1000).toFixed(1);
    process.stdout.write(`[dispatch] run=${runId} | engine=${opts.engine} | model=${baseRecord.model} | status=error | errorKind=process_crash | exit=1 | duration=${duration}s | inline=none | trace=${traceFile}\n[error-tail]\n${err?.message || err}\n`);
    process.exitCode = 1;
  }
}

// -------------------------------------------------------------------- worker execution mode

function settleWorkerCancelled(runId, scope, startedAtMs, errorHint = 'cancelled before harness spawn') {
  const durationMs = Math.max(0, Date.now() - startedAtMs);
  try {
    updateRun(runId, {
      status: 'cancelled',
      errorKind: 'cancelled',
      errorHint,
      exitCode: 130,
      durationMs,
      endedAtMs: Date.now(),
    }, scope);
  } catch {}
  return durationMs;
}

// Execute one pre-reserved run inside a forked worker. The parent (batch coordinator)
// has already created the run JSON with status 'reserved' and holds its write paths.
export async function executeTask(spec) {
  if (!spec || typeof spec !== 'object') throw new Error('executeTask requires a task spec.');
  const startedAtMs = Number.isFinite(spec.startedAtMs) && spec.startedAtMs > 0 ? spec.startedAtMs : Date.now();
  const engineName = sanitizeEngineName(spec.engine);
  const scope = spec.scope === 'legacy' ? 'legacy' : resolveScope(spec.scope || '');
  const runId = sanitizeRunId(spec.runId);
  if (!runId) throw new Error('executeTask requires spec.runId.');

  const resultBase = {
    runId,
    status: 'error',
    errorKind: '',
    errorHint: '',
    exitCode: 1,
    engine: engineName,
    model: spec.model || 'default',
    durationMs: 0,
    sessionId: spec.sessionId || '',
    toolCalls: null,
    tokens: '',
    outFile: spec.outFile ? path.resolve(spec.outFile) : '',
    traceFile: spec.traceFile ? path.resolve(spec.traceFile) : '',
    errorDetail: '',
    finalTextPreview: '',
    inlineBody: '',
    finalTextChars: 0,
    finalTextLines: 0,
    bodyTruncatedByCap: false,
    networkRetries: 0,
    terminationFailed: false,
  };

  // ---- pre-flight: cancelled BEFORE spawn? Never start the harness.
  const pre = readRun(runId, scope);
  if (!pre) {
    return {
      ...resultBase,
      status: 'error',
      errorKind: 'run_not_found',
      errorHint: `Reserved run "${runId}" was not found in scope "${scope}".`,
    };
  }
  if (pre.status === 'cancelled' || pre.status === 'cancel_requested') {
    const durationMs = settleWorkerCancelled(runId, scope, startedAtMs);
    return {
      ...resultBase,
      status: 'cancelled',
      errorKind: 'cancelled',
      errorHint: 'cancelled before harness spawn',
      exitCode: 130,
      durationMs,
      model: pre.model || resultBase.model,
      outFile: pre.outFile || resultBase.outFile,
      traceFile: pre.traceFile || resultBase.traceFile,
    };
  }
  if (isTerminalStatus(pre.status)) {
    // Already settled elsewhere (e.g. another supervisor won the race).
    return {
      ...resultBase,
      status: pre.status,
      errorKind: pre.errorKind || '',
      errorHint: pre.errorHint || '',
      exitCode: Number.isFinite(pre.exitCode) ? pre.exitCode : 1,
      durationMs: 0,
      model: pre.model || resultBase.model,
      outFile: pre.outFile || resultBase.outFile,
      traceFile: pre.traceFile || resultBase.traceFile,
    };
  }

  // ---- engine module
  let engineMod;
  try {
    engineMod = await loadEngineModule(engineName);
  } catch (err) {
    const message = String(err?.message || err);
    const durationMs = Math.max(0, Date.now() - startedAtMs);
    try {
      updateRun(runId, {
        status: 'error',
        errorKind: 'engine_unavailable',
        errorHint: '',
        errorDetail: message,
        exitCode: 1,
        durationMs,
        endedAtMs: Date.now(),
      }, scope);
    } catch {}
    return { ...resultBase, status: 'error', errorKind: 'engine_unavailable', errorDetail: message, durationMs };
  }

  const outFile = spec.outFile
    ? path.resolve(spec.outFile)
    : (pre.outFile ? path.resolve(pre.outFile) : '');
  const traceFile = spec.traceFile
    ? path.resolve(spec.traceFile)
    : (pre.traceFile ? path.resolve(pre.traceFile) : defaultTracePath(engineName, outFile, engineMod.traceExt || 'log'));
  const promptFile = path.resolve(spec.promptFile || pre.promptFile || '');
  const cwd = path.resolve(spec.cwd || pre.cwd || process.cwd());
  resultBase.outFile = outFile;
  resultBase.traceFile = traceFile;

  // ---- claim the reservation (CIM lookup happens OUTSIDE the registry lock).
  // Atomic CAS: only a still-queued/reserved member of a live batch whose group has NOT been
  // frozen may start the harness. This closes both the queued-cancel vs worker-claim race and
  // the dead-coordinator race (a worker that outlived its batch must not start the engine).
  // A connected direct parent proves coordinator identity without a CIM lookup.
  const expectedBatchInstanceId = String(spec.batchInstanceId || '');
  const expectedBatchCreationTime = String(spec.batchCreationTime || '');
  const batchPid = Number(spec.batchPid);

  // PID-reuse guard: `batchInstanceId` only proves worker<->reservation ownership; it cannot
  // prove that a still-alive `batchPid` is the SAME coordinator instance (Windows recycles
  // PIDs). If the creation time does not match, or the coordinator is gone, this orphaned
  // worker must never spawn the harness. The CIM lookup runs HERE — outside the registry lock.
  const isBatchReservation = Boolean(expectedBatchInstanceId || pre?.batchInstanceId || pre?.group || spec.group);
  const connectedParent = isBatchReservation && process.connected === true && batchPid === process.ppid;
  const supervisorCreationTime = connectedParent ? '' : getProcessCreationTime(process.pid);
  const requireIdentity = process.platform === 'win32' && isBatchReservation;
  const hasIdentity = Number.isInteger(batchPid) && batchPid > 0 && expectedBatchCreationTime && (!isBatchReservation || Boolean(expectedBatchInstanceId));
  if (!connectedParent && (requireIdentity || hasIdentity)) {
    let batchIdentity = hasIdentity ? checkProcessIdentity(batchPid, expectedBatchCreationTime) : 'unknown';
    if (requireIdentity && hasIdentity && batchIdentity === 'unknown') {
      await new Promise(resolve => setTimeout(resolve, 200));
      batchIdentity = checkProcessIdentity(batchPid, expectedBatchCreationTime);
    }
    if (batchIdentity !== 'match' && (requireIdentity || batchIdentity !== 'unknown')) {
      const durationMs = Math.max(0, Date.now() - startedAtMs);
      const errorHint = batchIdentity === 'mismatch'
        ? `batch coordinator pid=${batchPid} no longer matches batchCreationTime (PID reused); reservation reclaimed without spawning the harness`
        : batchIdentity === 'exited'
          ? 'batch coordinator is not alive; reservation reclaimed without spawning the harness'
          : 'batch coordinator identity could not be verified; reservation reclaimed without spawning the harness';
      const settled = updateRunCas(runId, {
        status: 'error',
        errorKind: 'batch_dead',
        errorHint,
        errorDetail: errorHint,
        exitCode: 1,
        durationMs,
        endedAtMs: Date.now(),
      }, scope, {
        allowedCurrentStatuses: ['queued', 'reserved'],
        // Never settle a record that has since been re-owned by another batch instance.
        ...(expectedBatchInstanceId ? { expectedBatchInstanceId } : {}),
      });
      const after = settled.run || readRun(runId, scope) || pre;
      return {
        ...resultBase,
        status: after?.status || 'error',
        errorKind: after?.errorKind || 'batch_dead',
        errorHint: after?.errorHint || errorHint,
        errorDetail: after?.errorDetail || errorHint,
        exitCode: Number.isFinite(after?.exitCode) ? after.exitCode : 1,
        durationMs,
        model: after?.model || resultBase.model,
        outFile: after?.outFile || resultBase.outFile,
        traceFile: after?.traceFile || resultBase.traceFile,
      };
    }
  }

  let claim;
  try {
    claim = updateRunCas(runId, {
      status: 'starting',
      supervisorPid: process.pid,
      supervisorCreationTime,
      startedAtMs,
      lastActivityAtMs: Date.now(),
    }, scope, {
      allowedCurrentStatuses: ['queued', 'reserved'],
      checkGroupNotCancelled: Boolean(spec.group || pre?.group),
      requireBatchAlive: isBatchReservation,
      ...(expectedBatchInstanceId ? { expectedBatchInstanceId } : (pre?.batchInstanceId ? { expectedBatchInstanceId: '__missing__' } : {})),
    });
  } catch (err) {
    return { ...resultBase, status: 'error', errorKind: 'worker_error', errorDetail: String(err?.stack || err) };
  }

  if (!claim.updated) {
    const cur = claim.run || readRun(runId, scope);
    if (!cur) {
      return {
        ...resultBase,
        status: 'error',
        errorKind: 'run_not_found',
        errorHint: `Reserved run "${runId}" disappeared from scope "${scope}".`,
      };
    }
    if (claim.reason === 'batch_dead' || claim.reason === 'batch_instance_mismatch') {
      // The coordinator that reserved this run is gone (or this worker belongs to a stale
      // batch instance): settle WITHOUT spawning the harness. The reservation no longer
      // owns its paths, so never leave it active forever.
      const durationMs = Math.max(0, Date.now() - startedAtMs);
      const errorHint = claim.reason === 'batch_dead'
        ? 'batch coordinator is not alive; reservation reclaimed without spawning the harness'
        : 'batch instance changed; this worker no longer owns the reservation';
      const settled = updateRunCas(runId, {
        status: 'error',
        errorKind: claim.reason,
        errorHint,
        errorDetail: errorHint,
        exitCode: 1,
        durationMs,
        endedAtMs: Date.now(),
      }, scope, {
        allowedCurrentStatuses: ['queued', 'reserved'],
        // Never settle a record that has since been re-owned by another batch instance.
        ...(expectedBatchInstanceId ? { expectedBatchInstanceId } : {}),
      });
      const after = settled.run || readRun(runId, scope) || cur;
      return {
        ...resultBase,
        status: after?.status || 'error',
        errorKind: after?.errorKind || claim.reason,
        errorHint: after?.errorHint || errorHint,
        errorDetail: after?.errorDetail || errorHint,
        exitCode: Number.isFinite(after?.exitCode) ? after.exitCode : 1,
        durationMs,
        model: after?.model || resultBase.model,
        outFile: after?.outFile || resultBase.outFile,
        traceFile: after?.traceFile || resultBase.traceFile,
      };
    }
    if (cur.status === 'cancelled' || cur.status === 'cancel_requested' || claim.reason === 'group_cancelled') {
      // Cancelled / group-frozen before we could claim: settle WITHOUT spawning the harness.
      const durationMs = settleWorkerCancelled(runId, scope, startedAtMs);
      return {
        ...resultBase,
        status: 'cancelled',
        errorKind: 'cancelled',
        errorHint: 'cancelled before harness spawn',
        exitCode: 130,
        durationMs,
        model: cur.model || resultBase.model,
        outFile: cur.outFile || resultBase.outFile,
        traceFile: cur.traceFile || resultBase.traceFile,
      };
    }
    if (isTerminalStatus(cur.status)) {
      return {
        ...resultBase,
        status: cur.status,
        errorKind: cur.errorKind || '',
        errorHint: cur.errorHint || '',
        exitCode: Number.isFinite(cur.exitCode) ? cur.exitCode : 1,
        model: cur.model || resultBase.model,
        outFile: cur.outFile || resultBase.outFile,
        traceFile: cur.traceFile || resultBase.traceFile,
      };
    }
    return {
      ...resultBase,
      status: 'error',
      errorKind: 'claim_conflict',
      errorHint: `Reservation state changed before claim (status=${cur.status || 'unknown'}${claim.reason ? `, reason=${claim.reason}` : ''}).`,
      exitCode: 1,
      model: cur.model || resultBase.model,
      outFile: cur.outFile || resultBase.outFile,
      traceFile: cur.traceFile || resultBase.traceFile,
    };
  }
  const claimed = claim.run;

  let liveSessionId = spec.sessionId || claimed.sessionId || '';
  let lastRunPatchAt = 0;
  let spawnedChildPid = 0;
  const wrappedSpawnToFiles = (bin, args, spawnOpts) => spawnToFiles(bin, args, {
    ...spawnOpts,
    onSpawn: (childPid) => {
      spawnedChildPid = childPid;
      const times = getWorkerCreationTimes(childPid);
      try {
        updateRun(runId, {
          status: 'running', childPid, childExited: false,
          childCreationTime: times.childCreationTime || '',
          supervisorCreationTime: times.supervisorCreationTime || supervisorCreationTime,
        }, scope);
      } catch {}
    },
    onHeartbeat: ({ totalBytes, grew, lastActivityAt }) => {
      let foundSession = '';
      if (!liveSessionId && typeof engineMod.extractSessionId === 'function') {
        try { foundSession = engineMod.extractSessionId(traceFile) || ''; } catch {}
        if (foundSession) liveSessionId = foundSession;
      }
      const now = Date.now();
      if (foundSession || (grew && now - lastRunPatchAt >= 2000)) {
        lastRunPatchAt = now;
        try {
          updateRun(runId, {
            ...(foundSession ? { sessionId: foundSession } : {}),
            lastActivityAtMs: lastActivityAt,
            traceBytes: totalBytes,
          }, scope);
        } catch {}
      }
    },
  }).then((outcome) => recordHarnessExit(runId, scope, outcome));

  let engineResult = null;
  let networkRetries = 0;
  try {
    if (!promptFile || !fs.existsSync(promptFile)) {
      throw new Error(`PromptFile not found: ${promptFile}`);
    }
    const rawPrompt = fs.readFileSync(promptFile, 'utf8');
    const promptText = spec.noGuidance ? rawPrompt : `${rawPrompt.trimEnd()}${RESULT_GUIDANCE}\n`;

    const retryOutcome = await runEngineWithNetworkRetries({
      engine: engineName,
      runId,
      scope,
      group: spec.group || pre.group || pre.groupId,
      maxRetries: resolveMaxNetworkRetries(engineName, spec.maxNetworkRetries),
      promptText,
      sessionId: liveSessionId,
      noGuidance: spec.noGuidance === true,
      runOnce: ({ sessionId: attemptSessionId, promptText: attemptPromptText }) => engineMod.run({
        ...spec,
        engine: engineName,
        runId,
        promptFile,
        promptText: attemptPromptText,
        sessionId: attemptSessionId,
        cwd,
        outFile,
        traceFile,
        collectQuota: spec.collectQuota !== false,
        spawnToFiles: wrappedSpawnToFiles,
        readTailLines,
      }),
      getLiveSessionId: () => liveSessionId,
      setLiveSessionId: (id) => { liveSessionId = id; },
      onRetry: ({ sessionId: retrySessionId }) => {
        try {
          updateRun(runId, {
            lastActivityAtMs: Date.now(),
            ...(retrySessionId ? { sessionId: retrySessionId } : {}),
          }, scope);
        } catch {}
      },
    });
    const result = retryOutcome.result;
    engineResult = result;
    networkRetries = retryOutcome.networkRetries;
    const totalDurationMs = retryOutcome.totalDurationMs;

    // Harness exited: parsing / result collection.
    try { updateRun(runId, { status: 'finishing', lastActivityAtMs: Date.now() }, scope); } catch {}

    const finalText = typeof result.finalText === 'string' ? result.finalText : '';
    if (outFile && finalText.length > 0) {
      fs.mkdirSync(path.dirname(outFile), { recursive: true });
      fs.writeFileSync(outFile, finalText, 'utf8');
    }

    const latestRec = readRun(runId, scope);
    const wasCancelled = runIsCancelled(runId, scope, spec.group || pre.group || pre.groupId, latestRec);
    // Engine-agnostic backstop: after a timeout/stall/cancel the recorded harness PID must
    // be gone. If it survived its kill, the record keeps reserving its output paths.
    const abortLike = wasCancelled
      || result.timedOut === true || result.stalled === true
      || result.status === 'timeout' || result.status === 'stalled';
    const leftoverChild = abortLike && Number(latestRec?.childPid) > 0 && isPidAliveFast(latestRec.childPid);
    const terminationFailed = result.terminationFailed === true || leftoverChild;
    const effectiveStatus = terminationFailed
      ? 'error'
      : (wasCancelled ? 'cancelled' : (result.status || 'error'));
    const { errorKind, errorHint } = wasCancelled
      ? { errorKind: 'cancelled', errorHint: 'cancelled by dispatch-ctl' }
      : classifyError({
          status: effectiveStatus,
          exitCode: result.exitCode,
          errorDetail: result.errorDetail || '',
          stopReason: result.stopReason || '',
        });
    const finalErrorKind = terminationFailed ? 'termination_failed' : (errorKind || '');
    const finalErrorHint = terminationFailed
      ? `harness child pid=${latestRec?.childPid || '?'} is still alive after kill request; its paths stay reserved`
      : (errorHint || '');
    const finalExit = effectiveStatus === 'ok' ? 0 : (wasCancelled && !terminationFailed ? 130 : (result.exitCode || 1));
    const durationMs = totalDurationMs > 0
      ? totalDurationMs
      : (Number.isFinite(result.durationMs) ? result.durationMs : Math.max(0, Date.now() - startedAtMs));
    const finalSessionId = result.sessionId || liveSessionId || '';
    const toolCalls = Number.isFinite(result.toolCalls) ? result.toolCalls : 0;
    const tokens = result.tokens == null ? '' : String(result.tokens);
    const inline = buildInlineBody(finalText.trim());

    try {
      updateRun(runId, {
        status: effectiveStatus,
        errorKind: finalErrorKind,
        errorHint: finalErrorHint,
        exitCode: finalExit,
        durationMs,
        model: result.model || spec.model || 'default',
        sessionId: finalSessionId,
        toolCalls,
        tokens,
        ...(result.quota ? { quota: result.quota } : {}),
        outFile,
        traceFile,
        // Immutable snapshot for later group summaries: never re-read outFile from disk.
        inlineBody: inline.text,
        bodyTruncatedByCap: inline.truncated,
        finalTextChars: inline.chars,
        finalTextLines: inline.lines,
        ...(networkRetries > 0 ? { networkRetries } : {}),
        ...(terminationFailed ? { terminationFailed: true } : {}),
        endedAtMs: Date.now(),
      }, scope, terminationFailed ? { allowTerminalOverwrite: true } : {});
    } catch {}

    const preview = buildTextPreview(finalText);
    return {
      ...resultBase,
      status: effectiveStatus,
      errorKind: finalErrorKind,
      errorHint: finalErrorHint,
      exitCode: finalExit,
      model: result.model || spec.model || 'default',
      durationMs,
      sessionId: finalSessionId,
      toolCalls,
      tokens,
      outFile,
      traceFile,
      errorDetail: result.errorDetail || '',
      finalTextPreview: preview.text,
      inlineBody: inline.text,
      finalTextChars: inline.chars,
      finalTextLines: inline.lines,
      bodyTruncatedByCap: inline.truncated,
      networkRetries,
      terminationFailed,
    };
  } catch (err) {
    const errorDetail = String(err?.stack || err);
    const durationMs = Math.max(0, Date.now() - startedAtMs);
    // A worker exception must NEVER hide a surviving harness: if the engine reported a
    // failed termination, or the recorded/spawned child pid is still alive, the record has
    // to stay `error / termination_failed` so its output paths remain reserved.
    const latestRec = readRun(runId, scope);
    const trackedChildPid = spawnedChildPid || Number(latestRec?.childPid) || 0;
    const childStillAlive = trackedChildPid > 0 && isPidAliveFast(trackedChildPid);
    const terminationFailed = engineResult?.terminationFailed === true || childStillAlive;
    const errorHint = terminationFailed
      ? `harness child pid=${trackedChildPid || '?'} is still alive after kill request; its paths stay reserved`
      : '';
    try {
      updateRun(runId, {
        status: 'error',
        errorKind: terminationFailed ? 'termination_failed' : 'worker_error',
        errorHint,
        errorDetail,
        exitCode: 1,
        durationMs,
        ...(terminationFailed ? { terminationFailed: true } : {}),
        endedAtMs: Date.now(),
      }, scope, terminationFailed ? { allowTerminalOverwrite: true } : {});
    } catch {}
    return {
      ...resultBase,
      status: 'error',
      errorKind: terminationFailed ? 'termination_failed' : 'worker_error',
      errorHint,
      exitCode: 1,
      errorDetail,
      durationMs,
      terminationFailed,
    };
  }
}

async function workerMain() {
  if (typeof process.send !== 'function') {
    console.error('[dispatch-worker] fatal: --worker requires an IPC channel (spawn via child_process.fork).');
    process.exit(2);
  }

  let started = false;

  const finishAndExit = (result) => {
    const code = result?.status === 'ok'
      ? 0
      : (Number.isFinite(result?.exitCode) && result.exitCode > 0 ? result.exitCode : 1);
    const fallback = setTimeout(() => process.exit(code), 5000);
    fallback.unref?.();
    try {
      process.send({ type: 'done', result }, () => {
        clearTimeout(fallback);
        process.exit(code);
      });
    } catch {
      clearTimeout(fallback);
      process.exit(code);
    }
  };

  process.on('message', async (msg) => {
    if (started) return;
    if (!msg || msg.type !== 'start' || !msg.spec) return;
    started = true;
    let result;
    try {
      result = await executeTask(msg.spec);
    } catch (err) {
      result = {
        runId: String(msg.spec?.runId || ''),
        status: 'error',
        errorKind: 'worker_error',
        errorHint: '',
        exitCode: 1,
        engine: String(msg.spec?.engine || ''),
        model: String(msg.spec?.model || 'default'),
        durationMs: 0,
        sessionId: String(msg.spec?.sessionId || ''),
        toolCalls: null,
        tokens: '',
        outFile: String(msg.spec?.outFile || ''),
        traceFile: String(msg.spec?.traceFile || ''),
        errorDetail: String(err?.stack || err),
        finalTextPreview: '',
        inlineBody: '',
        finalTextChars: 0,
        finalTextLines: 0,
        bodyTruncatedByCap: false,
        terminationFailed: false,
      };
    }
    finishAndExit(result);
  });

  process.on('disconnect', () => {
    if (!started) process.exit(0);
  });
}

const isDirectRun = process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));
if (isDirectRun) {
  main().catch((err) => {
    console.error(`[dispatch] fatal: ${err?.stack || err}`);
    process.exit(1);
  });
}
