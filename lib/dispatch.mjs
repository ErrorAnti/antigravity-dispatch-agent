// dispatch-lib/dispatch.mjs — Unified modular dispatcher for external agent harnesses.
// To add a new harness, drop `<name>.mjs` into `dispatch-lib/engines/` exporting `{ name, run(ctx) }`.
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { spawn, spawnSync } from 'node:child_process';
import { buildInlineSnapshot, renderInlineSnapshot, buildErrorTail, truncationNote } from './inline.mjs';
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
  readSafeTraceTail,
  registerRun,
  resolveScope,
  sanitizeEngineName,
  sanitizeRunId,
  updateRun,
  updateRunCas,
} from './runs.mjs';

const RESULT_GUIDANCE = [
  '',
  '---',
  '[Delivery Note] The parent agent only receives your final response, not intermediate tool outputs or reasoning. Be concise: include key conclusions, modified file paths, verification evidence, and unresolved issues. Omit step-by-step narration.',
  'For long replies, include a compact summary between standalone <!-- summary --> and <!-- /summary --> lines.',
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
function recordHarnessExit(runId, scope, outcome, guard = {}) {
  if (!outcome.terminationFailed) {
    try { updateRun(runId, { childExited: true }, scope, guard); } catch {}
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
  owner = null,
}) {
  const limit = resolveMaxNetworkRetries(engine, maxRetries);
  let attempt = 0;
  let networkRetries = 0;
  const retryStartedAt = Date.now();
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
    const current = readRun(runId, scope);
    if (owner && (!current || !['starting', 'running'].includes(current.status)
        || current.terminationFailed || current.startedAtMs !== owner.startedAtMs
        || current.supervisorPid !== process.pid || current.batchInstanceId !== owner.batchInstanceId)) break;
    attempt += 1;
    networkRetries += 1;
  }

  return {
    result: lastResult,
    totalDurationMs: Math.max(0, Date.now() - retryStartedAt),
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

export function modelFields(engine, model, effort) {
  return {
    model: String(model || '').trim().toLowerCase() || 'default',
    effort: engine === 'opencode' ? '' : String(effort || '').trim().toLowerCase() || (engine === 'codex' ? 'low' : ''),
  };
}

export function displayModel({ model, effort }) {
  return effort ? `${model}(${effort})` : model || 'default';
}

// Whitelist terminal fields. Raw engine output and IPC diagnostics never enter the registry.
export function buildTerminalPatch(result) {
  const terminationFailed = result.terminationFailed === true;
  const status = !terminationFailed && isTerminalStatus(result.status) ? result.status : 'error';
  const snapshot = result.finalText != null ? buildInlineSnapshot(result.finalText) : {
    summaryClipped: result.summaryClipped === true,
    inlineKind: result.inlineKind || 'none',
    inlineBody: result.inlineBody || '',
    inlineTail: result.inlineTail || '',
    verdict: result.verdict || '',
    finalTextChars: result.finalTextChars || 0,
    finalTextLines: result.finalTextLines || 0,
    bodyTruncatedByCap: result.bodyTruncatedByCap === true,
  };
  const endedAtMs = result.endedAtMs ?? Date.now();
  const startedAtMs = result.startedAtMs ?? endedAtMs - (result.durationMs || 0);
  return {
    ...snapshot,
    ...modelFields(result.engine, result.model, result.effort),
    startedAtMs, endedAtMs, durationMs: Math.max(0, endedAtMs - startedAtMs),
    networkRetries: result.networkRetries || 0,
    status, terminationFailed,
    ...(terminationFailed && Number(result.childPid) > 0 ? {
      childPid: result.childPid, childCreationTime: result.childCreationTime || '', childExited: false,
    } : {}),
    errorKind: terminationFailed ? 'termination_failed' : result.errorKind || '',
    errorHint: result.errorHint || '',
    errorTail: buildErrorTail(result.errorTail || result.errorDetail || (status === 'ok' ? '' : result.errorHint)),
    exitCode: status === 'ok' ? 0 : result.exitCode || 1,
    sessionId: result.sessionId || '',
    toolCalls: Number.isFinite(result.toolCalls) ? result.toolCalls : null,
    tokens: String(result.tokens ?? ''),
    ...(result.sandbox ? { sandbox: result.sandbox } : {}),
    ...(result.readPolicy !== undefined ? { readPolicy: result.readPolicy } : {}),
    ...(result.quota ? { quota: result.quota } : {}),
    outFile: result.outFile || '', traceFile: result.traceFile || '',
  };
}

// Only the owner may consult the trace, before publishing a terminal state.
function captureError(result, engine, traceFile) {
  if (result.status === 'ok' || result.errorDetail?.trim()) return result.errorDetail || '';
  try { return readSafeTraceTail(traceFile, { engine, maxLines: 8, maxBytes: 4800 }); }
  catch { return ''; }
}

export function persistTerminal(runId, patch, scope, expectedBatchInstanceId, allowedCurrentStatuses) {
  const saved = updateRunCas(runId, patch, scope, {
    expectedBatchInstanceId, allowedCurrentStatuses,
    allowTerminalOverwrite: patch.terminationFailed,
    preserveTerminationFailure: true,
  });
  if (!saved.updated) throw new Error(`Cannot finalize ${runId}: ${saved.reason}`);
  return saved.run;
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
    ...modelFields(opts.engine, opts.model?.trim() || engineMod.DEFAULT_MODEL, opts.effort),
    networkRetries: 0,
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

  const spawned = {};
  let liveSessionId = opts.sessionId || '';
  let lastRunPatchAt = startedAtMs;
  const wrappedSpawnToFiles = (bin, args, spawnOpts) => spawnToFiles(bin, args, {
    ...spawnOpts,
    onSpawn: (childPid) => {
      try {
        spawned.childPid = childPid;
        spawned.childCreationTime = '';
        spawned.childCreationTime = getProcessCreationTime(childPid);
        updateRun(runId, { ...spawned, childExited: false }, scope, { ifStartedAtMs: startedAtMs });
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

  let networkRetries = 0;
  try {
    const retryOutcome = await runEngineWithNetworkRetries({
      engine: opts.engine,
      runId,
      scope,
      owner: baseRecord,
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
      onRetry: ({ attempt, sessionId: retrySessionId }) => {
        networkRetries = attempt;
        // Keep `pulse` / `check` from calling the run stale while we sleep in backoff.
        try {
          updateRun(runId, {
            lastActivityAtMs: Date.now(),
            networkRetries,
            ...(retrySessionId ? { sessionId: retrySessionId } : {}),
          }, scope);
        } catch {}
      },
    });
    const result = retryOutcome.result;
    networkRetries = retryOutcome.networkRetries;
    const snapshot = buildInlineSnapshot(result.finalText);
    const rendered = renderInlineSnapshot(snapshot);
    const shouldTruncate = snapshot.bodyTruncatedByCap;

    let effectiveOutFile = outFile;
    if ((shouldTruncate || (opts.quiet && snapshot.finalTextChars)) && !effectiveOutFile) {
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
        console.error(`[dispatch] warning: cannot write ${effectiveOutFile} (${err.code || err.message})${opts.quiet ? '' : ', printing full response'}`);
        effectiveOutFile = '';
        outputFailed = true;
      }
    }

    const latestRec = readRun(runId, scope);
    const wasCancelled = latestRec?.status === 'cancelled' || latestRec?.status === 'cancel_requested';
    const abortLike = wasCancelled
      || result.timedOut === true || result.stalled === true
      || result.status === 'timeout' || result.status === 'stalled';
    const leftoverChild = abortLike && isPidAliveFast(spawned.childPid || latestRec?.childPid);
    const terminationFailed = result.terminationFailed === true || latestRec?.terminationFailed === true || leftoverChild;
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
    const patch = buildTerminalPatch({
      ...baseRecord, ...spawned, ...snapshot, status: effectiveStatus, errorKind: finalErrorKind,
      errorHint: finalErrorHint, exitCode: finalExit, terminationFailed,
      model: result.model || baseRecord.model, effort: result.effort ?? baseRecord.effort,
      sessionId: finalSessionId, networkRetries, outFile: effectiveOutFile,
      sandbox: result.sandbox, readPolicy: result.readPolicy,
      quota: result.quota, toolCalls: result.toolCalls, tokens: result.tokens,
      errorDetail: captureError(result, opts.engine, traceFile),
    });
    let persistenceFailed = false;
    try {
      const saved = updateRunCas(runId, patch, scope, {
        ifStartedAtMs: startedAtMs, allowTerminalOverwrite: terminationFailed, preserveTerminationFailure: true,
      });
      if (!saved.updated) throw new Error(saved.reason);
      Object.assign(patch, buildTerminalPatch(saved.run));
    } catch (err) {
      persistenceFailed = true;
      console.error(`[dispatch] failed to finalize ${runId}: ${err.message}`);
    }

    const inlineMode = opts.quiet ? 'none' : outputFailed ? 'full' : (rendered.text ? rendered.label : 'empty');
    const meta = [
      `run=${runId}`,
      ...(label ? [`label="${label}"`] : []),
      `engine=${opts.engine}`,
      `model=${displayModel(patch)}`,
      ...(patch.verdict ? [`verdict=${patch.verdict}`] : []),
      `status=${patch.status}`,
      ...(patch.errorKind ? [`errorKind=${patch.errorKind}`] : []),
      `exit=${patch.exitCode}`,
      `duration=${(patch.durationMs / 1000).toFixed(1)}s`,
      ...(networkRetries > 0 ? [`retries=${networkRetries}`] : []),
      `inline=${inlineMode}`,
    ];
    if (finalSessionId) meta.push(`session=${finalSessionId}`);
    if (Number.isFinite(result.toolCalls)) meta.push(`tools=${result.toolCalls}`);
    if (result.sandbox) meta.push(`sandbox=${result.sandbox}`);
    if (result.readPolicy === 'advisory') meta.push('readPolicy=advisory');
    if (result.tokens) meta.push(`tokens=${result.tokens}`);
    if (result.quota) meta.push(`quota=${result.quota}`);
    if (effectiveOutFile) meta.push(`out=${effectiveOutFile}`);
    meta.push(`trace=${result.traceFile || traceFile}`);

    process.stdout.write(`[dispatch] ${meta.join(' | ')}\n`);
    if (!opts.quiet && finalErrorHint) process.stdout.write(`[error-hint] ${finalErrorHint}\n`);
    if (outputFailed && !opts.quiet) {
      process.stdout.write(`\n${result.finalText}\n`);
    } else if (!opts.quiet && rendered.text) {
      process.stdout.write(`\n${rendered.text}\n`);
      if (rendered.truncated) process.stdout.write(truncationNote(snapshot) + '\n');
    } else if (!opts.quiet && patch.errorTail && !wasCancelled) {
      process.stdout.write(`\n[error-tail]\n${patch.errorTail}\n`);
    }
    process.exitCode = patch.exitCode || (persistenceFailed || (outputFailed && opts.quiet) ? 1 : 0);
  } catch (err) {
    const endedAtMs = Date.now();
    let outcome = { status: 'error', errorKind: 'process_crash', exitCode: 1 };
    try {
      const childPid = spawned.childPid || readRun(runId, scope)?.childPid;
      const crash = buildTerminalPatch({ ...baseRecord, ...spawned, status: 'error', errorKind: 'process_crash',
        errorDetail: err.message, sessionId: liveSessionId, networkRetries, endedAtMs,
        terminationFailed: isPidAliveFast(childPid) });
      const saved = updateRunCas(runId, crash, scope, { ifStartedAtMs: startedAtMs,
        allowTerminalOverwrite: crash.terminationFailed, preserveTerminationFailure: true });
      if (!saved.updated) throw new Error(saved.reason);
      outcome = saved.run;
    } catch (registryError) {
      console.error(`[dispatch] warning: failed to finalize ${runId}: ${registryError.message}`);
    }
    const duration = (Math.max(0, endedAtMs - startedAtMs) / 1000).toFixed(1);
    process.stdout.write(`[dispatch] run=${runId} | engine=${opts.engine} | model=${displayModel(baseRecord)} | status=${outcome.status} | errorKind=${outcome.errorKind} | exit=${outcome.exitCode} | duration=${duration}s | inline=none | trace=${traceFile}\n`);
    if (!opts.quiet) process.stdout.write(`[error-tail]\n${buildErrorTail(err?.message || err)}\n`);
    process.exitCode = outcome.exitCode;
  }
}

// -------------------------------------------------------------------- worker execution mode

// Execute one pre-reserved run inside a forked worker. The parent (batch coordinator)
// has already created the run JSON with status 'reserved' and holds its write paths.
export async function executeTask(spec) {
  if (!spec || typeof spec !== 'object') throw new Error('executeTask requires a task spec.');
  const startedAtMs = Number.isFinite(spec.startedAtMs) && spec.startedAtMs > 0 ? spec.startedAtMs : Date.now();
  const engineName = sanitizeEngineName(spec.engine);
  const scope = spec.scope === 'legacy' ? 'legacy' : resolveScope(spec.scope || '');
  const runId = sanitizeRunId(spec.runId);
  if (!runId) throw new Error('executeTask requires spec.runId.');

  const expectedBatchInstanceId = String(spec.batchInstanceId || '');
  const pre = readRun(runId, scope);
  const resultBase = {
    engine: engineName, startedAtMs,
    model: pre?.model || spec.model, effort: pre?.effort ?? spec.effort,
    sessionId: spec.sessionId || pre?.sessionId || '',
    outFile: pre?.outFile || spec.outFile, traceFile: pre?.traceFile || spec.traceFile,
  };
  const spawned = {};
  const terminal = fields => buildTerminalPatch({ ...resultBase, ...spawned, ...fields });
  const message = fields => ({ runId, engine: engineName, ...terminal(fields) });
  function settle(fields, allowed = ['queued', 'reserved', 'cancel_requested']) {
    const patch = terminal(fields);
    const result = { runId, engine: engineName, ...patch };
    try {
      const saved = persistTerminal(runId, patch, scope, expectedBatchInstanceId, patch.terminationFailed ? undefined : allowed);
      Object.assign(result, buildTerminalPatch(saved));
    } catch (err) {
      // Coordinator receives the complete terminal payload even when the CAS/write failed.
      result.persistenceError = err.message;
    }
    return result;
  }
  const cancelled = () => settle({ status: 'cancelled', errorKind: 'cancelled', exitCode: 130,
    errorHint: 'cancelled before harness spawn' });
  if (!pre) return message({ errorKind: 'run_not_found', errorHint: 'Reservation disappeared' });
  if ((pre.batchInstanceId || '') !== expectedBatchInstanceId) {
    return message({ errorKind: 'batch_instance_mismatch', errorHint: 'Reservation belongs to another batch' });
  }
  if (isTerminalStatus(pre.status)) return message(pre);
  if (pre.status === 'cancel_requested') return cancelled();

  // ---- engine module
  let engineMod;
  try {
    engineMod = await loadEngineModule(engineName);
  } catch (err) {
    return settle({ errorKind: 'engine_unavailable', errorDetail: String(err?.message || err) });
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
      const errorHint = batchIdentity === 'mismatch'
        ? `batch coordinator pid=${batchPid} no longer matches batchCreationTime (PID reused); reservation reclaimed without spawning the harness`
        : batchIdentity === 'exited'
          ? 'batch coordinator is not alive; reservation reclaimed without spawning the harness'
          : 'batch coordinator identity could not be verified; reservation reclaimed without spawning the harness';
      return settle({ errorKind: 'batch_dead', errorHint }, ['queued', 'reserved']);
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
      expectedBatchInstanceId,
    });
  } catch (err) {
    return message({ errorKind: 'worker_error', errorDetail: String(err?.stack || err) });
  }

  if (!claim.updated) {
    const cur = claim.run || readRun(runId, scope);
    if (!cur) return message({ errorKind: 'run_not_found' });
    if ((cur.batchInstanceId || '') !== expectedBatchInstanceId) return message({ errorKind: 'batch_instance_mismatch' });
    if (isTerminalStatus(cur.status)) return message(cur);
    if (cur.status === 'cancel_requested' || claim.reason === 'group_cancelled') return cancelled();
    if (claim.reason === 'batch_dead') {
      return settle({ errorKind: claim.reason, errorHint: 'batch coordinator is not alive' }, ['queued', 'reserved']);
    }
    return message({ errorKind: 'claim_conflict', errorHint: `Reservation changed: ${claim.reason}` });
  }
  const claimed = claim.run;
  const guard = { expectedBatchInstanceId, ifStartedAtMs: startedAtMs };
  let liveSessionId = spec.sessionId || claimed.sessionId || '';
  let lastRunPatchAt = 0;
  const wrappedSpawnToFiles = (bin, args, spawnOpts) => spawnToFiles(bin, args, {
    ...spawnOpts,
    onSpawn: (childPid) => {
      spawned.childPid = childPid;
      spawned.childCreationTime = '';
      const times = getWorkerCreationTimes(childPid);
      spawned.childCreationTime = times.childCreationTime || '';
      try {
        updateRun(runId, {
          status: 'running', childPid, childExited: false,
          childCreationTime: times.childCreationTime || '',
          supervisorCreationTime: times.supervisorCreationTime || supervisorCreationTime,
        }, scope, guard);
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
          }, scope, guard);
        } catch {}
      }
    },
  }).then((outcome) => recordHarnessExit(runId, scope, outcome, guard));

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
      owner: claimed,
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
      onRetry: ({ attempt, sessionId: retrySessionId }) => {
        networkRetries = attempt;
        try {
          updateRun(runId, {
            lastActivityAtMs: Date.now(),
            networkRetries,
            ...(retrySessionId ? { sessionId: retrySessionId } : {}),
          }, scope, guard);
        } catch {}
      },
    });
    const result = retryOutcome.result;
    engineResult = result;
    networkRetries = retryOutcome.networkRetries;

    // Harness exited: parsing / result collection.
    try { updateRun(runId, { status: 'finishing', lastActivityAtMs: Date.now() }, scope, guard); } catch {}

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
    const leftoverChild = abortLike && isPidAliveFast(spawned.childPid || latestRec?.childPid);
    const terminationFailed = result.terminationFailed === true || latestRec?.terminationFailed === true || leftoverChild;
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
      ? `harness child pid=${spawned.childPid || latestRec?.childPid || '?'} is still alive after kill request; its paths stay reserved`
      : (errorHint || '');
    const finalExit = effectiveStatus === 'ok' ? 0 : (wasCancelled && !terminationFailed ? 130 : (result.exitCode || 1));
    return settle({
      status: effectiveStatus, errorKind: finalErrorKind, errorHint: finalErrorHint,
      errorDetail: captureError(result, engineName, traceFile),
      exitCode: finalExit, terminationFailed, networkRetries, finalText,
      model: result.model || resultBase.model, effort: result.effort ?? resultBase.effort,
      sessionId: result.sessionId || liveSessionId, toolCalls: result.toolCalls,
      sandbox: result.sandbox, readPolicy: result.readPolicy,
      tokens: result.tokens, quota: result.quota,
    }, ['starting', 'running', 'finishing', 'cancel_requested']);
  } catch (err) {
    const errorDetail = String(err?.stack || err);
    // A worker exception must NEVER hide a surviving harness: if the engine reported a
    // failed termination, or the recorded/spawned child pid is still alive, the record has
    // to stay `error / termination_failed` so its output paths remain reserved.
    const latestRec = readRun(runId, scope);
    const trackedChildPid = spawned.childPid || Number(latestRec?.childPid) || 0;
    const childStillAlive = trackedChildPid > 0 && isPidAliveFast(trackedChildPid);
    const terminationFailed = engineResult?.terminationFailed === true || latestRec?.terminationFailed === true || childStillAlive;
    const errorHint = terminationFailed
      ? `harness child pid=${trackedChildPid || '?'} is still alive after kill request; its paths stay reserved`
      : '';
    return settle({
      status: 'error', errorKind: 'worker_error', errorHint, errorDetail,
      terminationFailed, networkRetries, sessionId: liveSessionId,
      model: engineResult?.model || resultBase.model, effort: engineResult?.effort ?? resultBase.effort,
      finalText: engineResult?.finalText,
    }, ['starting', 'running', 'finishing', 'cancel_requested']);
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
    if (!process.connected) return process.exit(code);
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
      result = { runId: msg.spec.runId, engine: msg.spec.engine,
        ...buildTerminalPatch({ ...msg.spec, status: 'error', errorKind: 'worker_error',
          errorDetail: String(err?.stack || err) }) };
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
