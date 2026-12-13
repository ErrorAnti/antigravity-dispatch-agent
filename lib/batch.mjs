// dispatch-lib/batch.mjs — Batch manifest pre-flight, bounded-concurrency worker orchestration, group finalization.
//
// One batch = one manifest = one group. All tasks are validated and atomically reserved BEFORE
// a single worker is forked (exit 2 on any pre-flight / reservation error, zero workers spawned).
// Workers are `dispatch.mjs --worker` processes driven over IPC; the coordinator re-reads the
// group freeze flag before every launch so a `dispatch-ctl cancel -Group` can never race a queued
// task into existence.
import crypto from 'node:crypto';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { fork } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { defaultTracePath } from './dispatch.mjs';
import {
  checkPathConflicts,
  enrichRunPulse,
  generateRunId,
  getProcessCreationTime,
  isPathReserved,
  isPidAliveFast,
  isTerminalStatus,
  listRuns,
  pruneOldRuns,
  readGroup,
  readRun,
  readSafeTraceTail,
  reserveRuns,
  resolveScope,
  sanitizeEngineName,
  sanitizeGroupId,
  sanitizeRunId,
  updateGroup,
  updateRun,
} from './runs.mjs';

const LIB_DIR = path.dirname(fileURLToPath(import.meta.url));
const ENGINES_DIR = path.join(LIB_DIR, 'engines');
const DISPATCH_PATH = path.join(LIB_DIR, 'dispatch.mjs');

const GROUP_INLINE_MAX_CHARS = 4000;
const GROUP_INLINE_MAX_LINES = 80;
const TASK_INLINE_MAX_CHARS = 2000;
const TASK_INLINE_MAX_LINES = 40;
const MAX_TIMEOUT_SEC = 2147483;
const QUOTA_TIMEOUT_MS = 6000;

const TOP_LEVEL_KEYS = ['version', 'group', 'concurrency', 'defaults', 'tasks'];
const TOP_LEVEL_KEY_SET = new Set(TOP_LEVEL_KEYS);
const COMMON_KEYS = ['engine', 'model', 'effort', 'mode', 'cwd', 'ephemeral', 'skipGitCheck', 'timeoutSec', 'idleTimeoutSec', 'maxNetworkRetries', 'noGuidance', 'label'];
const COMMON_KEY_SET = new Set(COMMON_KEYS);
const TASK_ONLY_KEYS = ['runId', 'promptFile', 'outFile', 'traceFile', 'sessionId', 'continueFrom'];
const TASK_ONLY_KEY_SET = new Set(TASK_ONLY_KEYS);
const ENGINE_SCOPED_KEYS = new Set(['model', 'effort', 'ephemeral', 'skipGitCheck', 'maxNetworkRetries']);

const hasOwn = (obj, key) => Object.prototype.hasOwnProperty.call(obj || {}, key);

function fail(message) {
  throw new Error(message);
}

function parseArgs(argv) {
  const opts = { manifest: '', group: '', scope: '', concurrency: -1, quiet: false, noJobWatch: false };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i] ?? '';
    switch (a) {
      case '--manifest': opts.manifest = next(); break;
      case '--group': opts.group = next(); break;
      case '--scope': opts.scope = next(); break;
      case '--concurrency': {
        const v = Number(next());
        opts.concurrency = Number.isInteger(v) ? v : -1;
        break;
      }
      case '--quiet': opts.quiet = true; break;
      case '--no-job-watch': opts.noJobWatch = true; break;
      default: break;
    }
  }
  return opts;
}

function preflightError(message) {
  process.stderr.write(`[dispatch-batch] status=error | stage=preflight | detail=${String(message).replace(/\r?\n/g, ' ')}\n`);
  process.exit(2);
}

function reserveError(message) {
  process.stderr.write(`[dispatch-batch] status=error | stage=reserve | detail=${String(message).replace(/\r?\n/g, ' ')}\n`);
  process.exit(2);
}

function validateCommonValues(obj, where) {
  const has = (k) => hasOwn(obj, k);
  if (has('engine') && (typeof obj.engine !== 'string' || !obj.engine.trim())) {
    fail(`${where}.engine must be a non-empty string.`);
  }
  if (has('model') && typeof obj.model !== 'string') fail(`${where}.model must be a string.`);
  if (has('effort') && typeof obj.effort !== 'string') fail(`${where}.effort must be a string.`);
  if (has('mode')) {
    if (typeof obj.mode !== 'string' || !['read', 'write'].includes(obj.mode.toLowerCase())) {
      fail(`${where}.mode must be "read" or "write".`);
    }
    obj.mode = obj.mode.toLowerCase();
  }
  if (has('cwd') && typeof obj.cwd !== 'string') fail(`${where}.cwd must be a string.`);
  if (has('ephemeral') && typeof obj.ephemeral !== 'boolean') fail(`${where}.ephemeral must be a boolean.`);
  if (has('skipGitCheck') && typeof obj.skipGitCheck !== 'boolean') fail(`${where}.skipGitCheck must be a boolean.`);
  if (has('noGuidance') && typeof obj.noGuidance !== 'boolean') fail(`${where}.noGuidance must be a boolean.`);
  if (has('label') && typeof obj.label !== 'string') fail(`${where}.label must be a string.`);
  for (const key of ['timeoutSec', 'idleTimeoutSec']) {
    if (!has(key)) continue;
    const v = obj[key];
    if (typeof v !== 'number' || !Number.isFinite(v) || v < 0 || v > MAX_TIMEOUT_SEC) {
      fail(`${where}.${key} must be a finite number between 0 and ${MAX_TIMEOUT_SEC}.`);
    }
  }
  if (has('maxNetworkRetries')) {
    const v = obj.maxNetworkRetries;
    if (typeof v !== 'number' || !Number.isInteger(v) || v < 0) {
      fail(`${where}.maxNetworkRetries must be a non-negative integer (engine default applies when omitted).`);
    }
  }
  for (const key of TASK_ONLY_KEYS) {
    if (has(key) && typeof obj[key] !== 'string') fail(`${where}.${key} must be a string.`);
  }
}

function allocateRunId(engine, hint, scope, usedRunIds) {
  for (let attempt = 0; attempt < 8; attempt++) {
    const candidate = generateRunId(engine, hint);
    if (usedRunIds.has(candidate)) continue;
    if (readRun(candidate, scope)) continue;
    return candidate;
  }
  return fail(`Failed to allocate a unique auto RunId for engine "${engine}" after 8 attempts.`);
}

function generateGroupId(scope) {
  for (let attempt = 0; attempt < 8; attempt++) {
    const now = new Date();
    const hhmm = `${String(now.getHours()).padStart(2, '0')}${String(now.getMinutes()).padStart(2, '0')}`;
    const candidate = `grp-${hhmm}-${crypto.randomBytes(3).toString('hex')}`;
    if (!readGroup(candidate, scope)) return candidate;
  }
  return fail('Failed to auto-generate a unique group id.');
}

async function buildPlan(opts, batchCreationTime = '') {
  let manifestPath;
  try {
    manifestPath = path.resolve(opts.manifest);
  } catch (err) {
    fail(`Invalid manifest path: ${err.message}`);
  }
  if (!fs.existsSync(manifestPath)) fail(`Manifest not found: ${manifestPath}`);

  let raw = '';
  try {
    raw = fs.readFileSync(manifestPath, 'utf8');
  } catch (err) {
    fail(`Failed to read manifest: ${err.message}`);
  }
  raw = raw.replace(/^\uFEFF/, '');
  let data;
  try {
    data = JSON.parse(raw);
  } catch (err) {
    fail(`Invalid JSON in manifest: ${err.message}`);
  }
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    fail('Manifest root must be a JSON object.');
  }
  for (const key of Object.keys(data)) {
    if (!TOP_LEVEL_KEY_SET.has(key)) {
      fail(`Unknown manifest key "${key}" (allowed: ${TOP_LEVEL_KEYS.join(', ')}).`);
    }
  }
  if (hasOwn(data, 'version') && data.version !== 1) {
    fail(`Unsupported manifest version "${data.version}" (supported: 1).`);
  }

  let scope;
  try {
    scope = resolveScope(opts.scope);
  } catch (err) {
    fail(err.message);
  }

  let manifestGroup = '';
  if (hasOwn(data, 'group')) {
    if (typeof data.group !== 'string') fail('manifest.group must be a string.');
    manifestGroup = sanitizeGroupId(data.group);
  }
  let cliGroup = '';
  if (opts.group) cliGroup = sanitizeGroupId(opts.group);
  if (cliGroup && manifestGroup && cliGroup !== manifestGroup) {
    fail(`Group mismatch: --group "${cliGroup}" vs manifest.group "${manifestGroup}".`);
  }
  const groupId = cliGroup || manifestGroup || generateGroupId(scope);

  let concurrency = 0;
  if (hasOwn(data, 'concurrency')) {
    if (!Number.isInteger(data.concurrency) || data.concurrency < 0) {
      fail('manifest.concurrency must be a non-negative integer (0 = unlimited parallel launch).');
    }
    concurrency = data.concurrency;
  }
  if (Number.isInteger(opts.concurrency) && opts.concurrency >= 0) concurrency = opts.concurrency;

  const defaults = hasOwn(data, 'defaults') ? data.defaults : {};
  if (!defaults || typeof defaults !== 'object' || Array.isArray(defaults)) {
    fail('manifest.defaults must be an object.');
  }
  for (const key of Object.keys(defaults)) {
    if (TASK_ONLY_KEY_SET.has(key)) {
      fail(`manifest.defaults does not accept task-only key "${key}" (allowed: ${COMMON_KEYS.join(', ')}).`);
    }
    if (!COMMON_KEY_SET.has(key)) {
      fail(`Unknown manifest.defaults key "${key}" (allowed: ${COMMON_KEYS.join(', ')}).`);
    }
  }
  validateCommonValues(defaults, 'manifest.defaults');

  if (!Array.isArray(data.tasks) || data.tasks.length === 0) {
    fail('manifest.tasks must be a non-empty array.');
  }
  const taskList = data.tasks.map((task, index) => {
    if (!task || typeof task !== 'object' || Array.isArray(task)) {
      fail(`manifest.tasks[${index}] must be an object.`);
    }
    for (const key of Object.keys(task)) {
      if (!COMMON_KEY_SET.has(key) && !TASK_ONLY_KEY_SET.has(key)) {
        fail(`Unknown key "${key}" in manifest.tasks[${index}] (allowed: ${[...COMMON_KEYS, ...TASK_ONLY_KEYS].join(', ')}).`);
      }
    }
    validateCommonValues(task, `manifest.tasks[${index}]`);
    return task;
  });

  const baseDir = path.dirname(manifestPath);
  const batchInstanceId = crypto.randomUUID();
  const nowMs = Date.now();
  const engineMods = new Map();
  const usedRunIds = new Set();
  const resumedSessions = new Map();
  const records = [];
  const planTasks = [];
  const defaultEngineRaw = typeof defaults.engine === 'string' ? defaults.engine.trim() : '';
  let defaultEngine = '';
  if (defaultEngineRaw) defaultEngine = sanitizeEngineName(defaultEngineRaw);

  for (let index = 0; index < taskList.length; index++) {
    const task = taskList[index];
    const where = `manifest.tasks[${index}]`;
    const hasTaskEngine = hasOwn(task, 'engine');
    const engineRaw = hasTaskEngine ? String(task.engine || '').trim() : defaultEngineRaw;
    if (!engineRaw) {
      fail(`${where} is missing "engine" (set it on the task or in manifest.defaults.engine).`);
    }
    const engine = sanitizeEngineName(engineRaw);
    const engineSwitched = hasTaskEngine && Boolean(defaultEngine) && engine !== defaultEngine;

    const merged = {};
    for (const key of COMMON_KEYS) {
      if (key === 'engine') continue;
      if (hasOwn(task, key)) {
        merged[key] = task[key];
      } else if (hasOwn(defaults, key) && !(engineSwitched && ENGINE_SCOPED_KEYS.has(key))) {
        merged[key] = defaults[key];
      }
    }
    for (const key of TASK_ONLY_KEYS) {
      if (hasOwn(task, key)) merged[key] = task[key];
    }

    if (!engineMods.has(engine)) {
      const engineFile = path.join(ENGINES_DIR, `${engine}.mjs`);
      if (!fs.existsSync(engineFile)) {
        fail(`Unknown engine "${engine}" for ${where}: engines/${engine}.mjs does not exist.`);
      }
      let mod;
      try {
        mod = await import(pathToFileURL(engineFile).href);
      } catch (err) {
        fail(`Failed to load engine "${engine}": ${err.message}`);
      }
      if (typeof mod.run !== 'function') fail(`Engine "${engine}" does not export run(ctx).`);
      engineMods.set(engine, mod);
    }
    const engineMod = engineMods.get(engine);

    if (typeof merged.promptFile !== 'string' || !merged.promptFile.trim()) {
      fail(`${where}.promptFile is required.`);
    }
    const promptFile = path.resolve(baseDir, merged.promptFile);
    let promptStat;
    try {
      promptStat = fs.statSync(promptFile);
    } catch {
      fail(`${where}.promptFile not found: ${promptFile}`);
    }
    if (!promptStat.isFile()) fail(`${where}.promptFile is not a file: ${promptFile}`);
    try {
      fs.accessSync(promptFile, fs.constants.R_OK);
    } catch {
      fail(`${where}.promptFile is not readable: ${promptFile}`);
    }

    const cwdRaw = merged.cwd === undefined || merged.cwd === '' ? '.' : merged.cwd;
    const cwd = path.resolve(baseDir, cwdRaw);
    let cwdStat;
    try {
      cwdStat = fs.statSync(cwd);
    } catch {
      fail(`${where}.cwd not found: ${cwd}`);
    }
    if (!cwdStat.isDirectory()) fail(`${where}.cwd is not a directory: ${cwd}`);

    const mode = merged.mode || 'read';
    const timeoutSec = merged.timeoutSec === undefined ? 0 : merged.timeoutSec;
    const idleTimeoutSec = merged.idleTimeoutSec === undefined ? 0 : merged.idleTimeoutSec;

    let continueSessionId = '';
    if (merged.continueFrom) {
      let prevId;
      try {
        prevId = sanitizeRunId(merged.continueFrom);
      } catch (err) {
        fail(`${where}.continueFrom: ${err.message}`);
      }
      const prev = readRun(prevId, scope);
      if (!prev) fail(`${where}.continueFrom run not found in scope "${scope}": ${prevId}`);
      const prevPulse = enrichRunPulse(prev);
      if (prevPulse.alive) fail(`${where}.continueFrom run "${prevId}" is still running.`);
      if (!isTerminalStatus(prev.status)) {
        fail(`${where}.continueFrom run "${prevId}" is not terminal (status=${prev.status || 'unknown'}).`);
      }
      if (prev.engine !== engine) {
        fail(`${where}.continueFrom engine mismatch: "${prev.engine}" vs "${engine}".`);
      }
      if (!prev.sessionId) fail(`${where}.continueFrom run "${prevId}" has no persisted sessionId.`);
      continueSessionId = prev.sessionId;
      if (merged.sessionId && merged.sessionId !== continueSessionId) {
        fail(`${where}.sessionId "${merged.sessionId}" conflicts with continueFrom session "${continueSessionId}".`);
      }
    }
    const sessionId = continueSessionId || merged.sessionId || '';

    // One in-batch set keyed by `${engine}:${sessionId}` covering BOTH explicit -SessionId
    // and continueFrom-resolved sessions. The same check is repeated atomically (across
    // all scopes and against live runs) inside reserveRuns.
    if (sessionId) {
      const sessionKey = `${engine}:${sessionId}`;
      if (resumedSessions.has(sessionKey)) {
        fail(`${where} and ${resumedSessions.get(sessionKey)} both use sessionId "${sessionId}" for engine "${engine}" in the same batch.`);
      }
      resumedSessions.set(sessionKey, where);
      const inUse = listRuns({ allScopes: true }).find(
        (r) => r.engine === engine && r.sessionId === sessionId && isPathReserved(r)
      );
      if (inUse) {
        fail(`${where} session "${sessionId}" is currently in use by active run "${inUse.runId}".`);
      }
    }

    let runId = '';
    if (merged.runId) {
      try {
        runId = sanitizeRunId(merged.runId);
      } catch (err) {
        fail(`${where}.runId: ${err.message}`);
      }
      if (usedRunIds.has(runId)) fail(`Duplicate RunId "${runId}" in manifest (${where}).`);
    } else {
      const hint = (merged.label && String(merged.label).trim())
        || path.basename(promptFile, path.extname(promptFile));
      runId = allocateRunId(engine, hint, scope, usedRunIds);
    }
    usedRunIds.add(runId);

    let outFile = merged.outFile ? path.resolve(baseDir, merged.outFile) : '';
    if (!outFile) {
      outFile = path.join(
        os.tmpdir(),
        `dispatch-batch-${groupId}-${runId}-${crypto.randomBytes(4).toString('hex')}.out.md`
      );
    }
    const traceExt = typeof engineMod.traceExt === 'string' && engineMod.traceExt ? engineMod.traceExt : 'log';
    const traceFile = merged.traceFile
      ? path.resolve(baseDir, merged.traceFile)
      : defaultTracePath(engine, outFile, traceExt);
    const stderrFile = typeof engineMod.deriveStderrPath === 'function'
      ? engineMod.deriveStderrPath(traceFile)
      : '';

    const label = merged.label ? String(merged.label).trim().slice(0, 80) : '';
    const record = {
      runId,
      scope,
      group: groupId,
      batchInstanceId,
      batchPid: process.pid,
      batchCreationTime,
      label,
      engine,
      model: merged.model || '',
      effort: merged.effort || '',
      mode,
      cwd,
      promptFile,
      outFile,
      traceFile,
      stderrFile,
      sessionId,
      timeoutSec,
      idleTimeoutSec,
      ephemeral: merged.ephemeral === true,
      skipGitCheck: merged.skipGitCheck === true,
      noGuidance: merged.noGuidance === true,
      ...(Number.isInteger(merged.maxNetworkRetries) ? { maxNetworkRetries: merged.maxNetworkRetries } : {}),
      supervisorPid: 0,
      childPid: 0,
      status: 'queued',
      createdAtMs: nowMs,
      traceBytes: 0,
      source: 'batch',
    };
    records.push(record);
    planTasks.push({
      index,
      runId,
      engine,
      model: record.model,
      effort: record.effort,
      mode,
      cwd,
      promptFile,
      outFile,
      traceFile,
      stderrFile,
      sessionId,
      timeoutSec,
      idleTimeoutSec,
      ephemeral: record.ephemeral,
      skipGitCheck: record.skipGitCheck,
      noGuidance: record.noGuidance,
      ...(Number.isInteger(record.maxNetworkRetries) ? { maxNetworkRetries: record.maxNetworkRetries } : {}),
      label,
    });
  }

  // Pure in-batch conflict scan (active-run collisions are re-checked atomically in reserveRuns).
  checkPathConflicts(records, [], [manifestPath]);

  const groupRecord = {
    groupId,
    batchInstanceId,
    scope,
    status: 'running',
    cancelRequested: false,
    batchPid: process.pid,
    batchCreationTime,
    manifestPath,
    runIds: records.map((r) => r.runId),
    createdAtMs: nowMs,
    startedAtMs: nowMs,
  };

  return {
    manifestPath,
    scope,
    groupId,
    concurrency,
    engineMods,
    records,
    planTasks,
    groupRecord,
  };
}

// -------------------------------------------------------------------- worker execution

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function resultFromRecord(record, task, startedAtMs) {
  const durationMs = Number.isFinite(record?.durationMs)
    ? record.durationMs
    : Math.max(0, Date.now() - startedAtMs);
  return {
    runId: task.runId,
    status: record?.status || 'error',
    errorKind: record?.errorKind || '',
    errorHint: record?.errorHint || '',
    exitCode: Number.isFinite(record?.exitCode) ? record.exitCode : 1,
    engine: task.engine,
    model: record?.model || task.model || 'default',
    durationMs,
    sessionId: record?.sessionId || task.sessionId || '',
    toolCalls: Number.isFinite(record?.toolCalls) ? record.toolCalls : null,
    tokens: record?.tokens == null ? '' : String(record.tokens),
    networkRetries: Number.isFinite(record?.networkRetries) ? record.networkRetries : 0,
    outFile: record?.outFile || task.outFile,
    traceFile: record?.traceFile || task.traceFile,
    errorDetail: record?.errorDetail || record?.errorHint || '',
    finalTextPreview: record?.inlineBody || '',
    inlineBody: typeof record?.inlineBody === 'string' ? record.inlineBody : '',
    finalTextChars: Number.isFinite(record?.finalTextChars) ? record.finalTextChars : 0,
    finalTextLines: Number.isFinite(record?.finalTextLines) ? record.finalTextLines : 0,
    bodyTruncatedByCap: record?.bodyTruncatedByCap === true,
    terminationFailed: record?.terminationFailed === true,
  };
}

function normalizeResult(result, task, startedAtMs) {
  const res = result && typeof result === 'object' ? result : {};
  // A failed termination always wins: the harness may still be alive, so the record can
  // never be reported as a normal error/ok (its paths must stay reserved).
  const terminationFailed = res.terminationFailed === true;
  return {
    runId: res.runId || task.runId,
    status: terminationFailed ? 'error' : (typeof res.status === 'string' && res.status ? res.status : 'error'),
    errorKind: terminationFailed ? 'termination_failed' : (res.errorKind || ''),
    errorHint: res.errorHint || '',
    exitCode: Number.isFinite(res.exitCode) ? res.exitCode : (res.status === 'ok' ? 0 : 1),
    engine: res.engine || task.engine,
    model: res.model || task.model || 'default',
    durationMs: Number.isFinite(res.durationMs) ? res.durationMs : Math.max(0, Date.now() - startedAtMs),
    sessionId: res.sessionId || '',
    toolCalls: Number.isFinite(res.toolCalls) ? res.toolCalls : null,
    tokens: res.tokens == null ? '' : String(res.tokens),
    networkRetries: Number.isFinite(res.networkRetries) ? res.networkRetries : 0,
    outFile: res.outFile || task.outFile,
    traceFile: res.traceFile || task.traceFile,
    errorDetail: res.errorDetail || '',
    finalTextPreview: res.finalTextPreview || '',
    inlineBody: typeof res.inlineBody === 'string' ? res.inlineBody : '',
    finalTextChars: Number.isFinite(res.finalTextChars) ? res.finalTextChars : 0,
    finalTextLines: Number.isFinite(res.finalTextLines) ? res.finalTextLines : 0,
    bodyTruncatedByCap: res.bodyTruncatedByCap === true || typeof res.inlineBody !== 'string',
    terminationFailed,
  };
}

function settleCancelledBeforeLaunch(task, scope, record, startedAtMs) {
  if (record && isTerminalStatus(record.status)) return resultFromRecord(record, task, startedAtMs);
  if (!record || record.status !== 'cancelled') {
    try {
      updateRun(task.runId, {
        status: 'cancelled',
        errorKind: 'cancelled',
        errorHint: 'cancelled before harness spawn',
        exitCode: 130,
        durationMs: 0,
        endedAtMs: Date.now(),
      }, scope);
    } catch {}
  }
  const latest = readRun(task.runId, scope) || record;
  if (latest && isTerminalStatus(latest.status)) return resultFromRecord(latest, task, startedAtMs);
  return {
    runId: task.runId,
    status: 'cancelled',
    errorKind: 'cancelled',
    errorHint: 'cancelled before harness spawn',
    exitCode: 130,
    engine: task.engine,
    model: latest?.model || task.model || 'default',
    durationMs: 0,
    sessionId: latest?.sessionId || '',
    toolCalls: null,
    tokens: '',
    outFile: latest?.outFile || task.outFile,
    traceFile: latest?.traceFile || task.traceFile,
    errorDetail: '',
    finalTextPreview: '',
    inlineBody: '',
    finalTextChars: 0,
    finalTextLines: 0,
    bodyTruncatedByCap: false,
    terminationFailed: false,
    cancelledBeforeLaunch: true,
  };
}

// Finalize a run after its worker process exited / lost IPC without sending `done`.
// Order matters:
//   1. A surviving harness child ALWAYS wins (terminationFailed keeps paths reserved).
//   2. A persisted terminal result is adopted verbatim (the worker may have written it
//      just before its IPC channel died) instead of being overwritten with `cancelled`.
//   3. Only then are group-cancel / crash statuses applied.
export async function settleAfterWorkerExit({ task, scope, groupId, startedAtMs, reason }) {
  await delay(120);
  const latest = readRun(task.runId, scope);
  const groupNow = groupId ? readGroup(groupId, scope) : null;
  const childPid = Number(latest?.childPid) || 0;
  const childAlive = childPid > 0 && isPidAliveFast(childPid);
  const durationMs = Math.max(0, Date.now() - startedAtMs);

  if (childAlive) {
    const cancellationRequested = groupNow?.cancelRequested === true
      || latest?.status === 'cancel_requested'
      || latest?.status === 'cancelled';
    const errorHint = cancellationRequested
      ? 'cancelled but the harness child is still alive'
      : 'worker exited but harness child is still alive';
    const detail = `${reason}\nharness child pid=${childPid} is still alive; NOT killed (terminationFailed=true)`;
    try {
      updateRun(task.runId, {
        status: 'error',
        errorKind: 'termination_failed',
        errorHint,
        errorDetail: detail,
        terminationFailed: true,
        exitCode: 1,
        durationMs,
        endedAtMs: Date.now(),
      }, scope, { allowTerminalOverwrite: true });
    } catch {}
    return {
      runId: task.runId,
      status: 'error',
      errorKind: 'termination_failed',
      errorHint,
      exitCode: 1,
      engine: task.engine,
      model: latest?.model || task.model || 'default',
      durationMs,
      sessionId: latest?.sessionId || '',
      toolCalls: null,
      tokens: '',
      outFile: latest?.outFile || task.outFile,
      traceFile: latest?.traceFile || task.traceFile,
      errorDetail: detail,
      finalTextPreview: '',
      inlineBody: '',
      finalTextChars: 0,
      finalTextLines: 0,
      bodyTruncatedByCap: false,
      terminationFailed: true,
    };
  }

  // Adopt a terminal result persisted by the (now gone) worker before its IPC was lost.
  if (latest && isTerminalStatus(latest.status)) {
    return resultFromRecord(latest, task, startedAtMs);
  }

  const cancellationRequested = groupNow?.cancelRequested === true
    || latest?.status === 'cancel_requested'
    || latest?.status === 'cancelled';
  if (cancellationRequested) {
    if (latest && !isTerminalStatus(latest.status)) {
      try {
        updateRun(task.runId, {
          status: 'cancelled',
          errorKind: 'cancelled',
          errorHint: 'cancelled while worker exited',
          exitCode: 130,
          durationMs,
          endedAtMs: Date.now(),
        }, scope);
      } catch {}
    }
    const after = readRun(task.runId, scope) || latest;
    return resultFromRecord({ ...(after || {}), status: 'cancelled', errorKind: 'cancelled' }, task, startedAtMs);
  }

  try {
    updateRun(task.runId, {
      status: 'error',
      errorKind: 'process_crash',
      errorHint: 'worker exited without a done message',
      errorDetail: reason,
      exitCode: 1,
      durationMs,
      endedAtMs: Date.now(),
    }, scope);
  } catch {}
  return {
    runId: task.runId,
    status: 'error',
    errorKind: 'process_crash',
    errorHint: 'worker exited without a done message',
    exitCode: 1,
    engine: task.engine,
    model: latest?.model || task.model || 'default',
    durationMs,
    sessionId: latest?.sessionId || '',
    toolCalls: null,
    tokens: '',
    outFile: latest?.outFile || task.outFile,
    traceFile: latest?.traceFile || task.traceFile,
    errorDetail: reason,
    finalTextPreview: '',
    inlineBody: '',
    finalTextChars: 0,
    finalTextLines: 0,
    bodyTruncatedByCap: false,
    terminationFailed: false,
  };
}

function forkTask(task, scope, groupId, startedAtMs, batchInstanceId, batchCreationTime) {
  return new Promise((resolve) => {
    let finished = false;
    let crashHandling = false;
    let child = null;

    const finish = (result) => {
      if (finished) return;
      finished = true;
      try { child?.removeAllListeners('message'); } catch {}
      resolve(normalizeResult(result, task, startedAtMs));
    };

    const crash = async (reason) => {
      if (finished || crashHandling) return;
      crashHandling = true;
      try {
        if (finished) return;
        finish(await settleAfterWorkerExit({ task, scope, groupId, startedAtMs, reason }));
      } catch (err) {
        finish({
          runId: task.runId,
          status: 'error',
          errorKind: 'batch_coordinator_error',
          errorDetail: String(err?.stack || err),
          exitCode: 1,
          engine: task.engine,
          model: task.model || 'default',
          durationMs: Math.max(0, Date.now() - startedAtMs),
          outFile: task.outFile,
          traceFile: task.traceFile,
        });
      }
    };

    try {
      child = fork(DISPATCH_PATH, ['--worker'], {
        stdio: ['ignore', 'ignore', 'ignore', 'ipc'],
        windowsHide: true,
      });
    } catch (err) {
      finish({
        runId: task.runId,
        status: 'error',
        errorKind: 'worker_spawn_failed',
        errorDetail: String(err?.message || err),
        engine: task.engine,
        model: task.model || 'default',
        outFile: task.outFile,
        traceFile: task.traceFile,
      });
      return;
    }

    child.on('message', (msg) => {
      if (!msg || msg.type !== 'done') return;
      let payload = msg.result || {
        runId: task.runId,
        status: 'error',
        errorKind: 'worker_protocol_error',
        errorDetail: 'worker sent done without a result payload',
        engine: task.engine,
        model: task.model || 'default',
        outFile: task.outFile,
        traceFile: task.traceFile,
      };
      // Never let an IPC result downgrade a record that already proves a surviving harness:
      // re-read the persisted record and force the termination_failed terminal state.
      let persisted = null;
      try { persisted = readRun(task.runId, scope); } catch { persisted = null; }
      if (payload?.terminationFailed === true || persisted?.terminationFailed === true) {
        payload = {
          ...payload,
          status: 'error',
          errorKind: 'termination_failed',
          errorHint: payload?.errorHint || persisted?.errorHint || 'harness process is still alive after kill request',
          exitCode: Number.isFinite(payload?.exitCode) && payload.exitCode > 0 ? payload.exitCode : 1,
          terminationFailed: true,
        };
        if (persisted && (persisted.terminationFailed !== true
          || persisted.status !== 'error'
          || persisted.errorKind !== 'termination_failed')) {
          try {
            updateRun(task.runId, {
              status: 'error',
              errorKind: 'termination_failed',
              errorHint: payload.errorHint,
              terminationFailed: true,
            }, scope, { allowTerminalOverwrite: true });
          } catch {}
        }
      }
      finish(payload);
    });
    child.once('error', (err) => {
      void crash(`worker error event: ${err?.message || err}`);
    });
    child.once('exit', (code, signal) => {
      if (finished) return;
      // Give an in-flight IPC 'done' message a chance to land before declaring a crash.
      setTimeout(() => {
        if (finished) return;
        void crash(`worker exited without done (code=${code}${signal ? `, signal=${signal}` : ''})`);
      }, 300);
    });
    child.once('disconnect', () => {
      if (finished) return;
      setTimeout(() => {
        if (finished) return;
        void crash('worker IPC disconnected without done');
      }, 150);
    });

    const spec = {
      runId: task.runId,
      engine: task.engine,
      model: task.model,
      effort: task.effort,
      mode: task.mode,
      cwd: task.cwd,
      promptFile: task.promptFile,
      outFile: task.outFile,
      traceFile: task.traceFile,
      stderrFile: task.stderrFile,
      sessionId: task.sessionId,
      timeoutSec: task.timeoutSec,
      idleTimeoutSec: task.idleTimeoutSec,
      ephemeral: task.ephemeral,
      skipGitCheck: task.skipGitCheck,
      noGuidance: task.noGuidance,
      ...(Number.isInteger(task.maxNetworkRetries) ? { maxNetworkRetries: task.maxNetworkRetries } : {}),
      label: task.label,
      scope,
      group: groupId,
      batchInstanceId,
      batchPid: process.pid,
      batchCreationTime,
      startedAtMs,
      collectQuota: false,
    };
    try {
      child.send({ type: 'start', spec }, (err) => {
        if (err) void crash(`failed to send start: ${err.message}`);
      });
    } catch (err) {
      void crash(`failed to send start: ${err.message || err}`);
    }
  });
}

function launchTask(task, scope, groupId, batchInstanceId, batchCreationTime) {
  const startedAtMs = Date.now();
  const groupNow = readGroup(groupId, scope);
  const record = readRun(task.runId, scope);
  if (!record) {
    return Promise.resolve({
      runId: task.runId,
      status: 'error',
      errorKind: 'run_not_found',
      errorHint: `Reserved run "${task.runId}" disappeared from scope "${scope}".`,
      exitCode: 1,
      engine: task.engine,
      model: task.model || 'default',
      durationMs: 0,
      sessionId: '',
      toolCalls: null,
      tokens: '',
      outFile: task.outFile,
      traceFile: task.traceFile,
      errorDetail: '',
      finalTextPreview: '',
      inlineBody: '',
      finalTextChars: 0,
      finalTextLines: 0,
      bodyTruncatedByCap: false,
      terminationFailed: false,
    });
  }
  if (isTerminalStatus(record.status)) {
    return Promise.resolve(resultFromRecord(record, task, startedAtMs));
  }
  if (groupNow?.cancelRequested === true || record.status === 'cancelled' || record.status === 'cancel_requested') {
    return Promise.resolve(settleCancelledBeforeLaunch(task, scope, record, startedAtMs));
  }
  return forkTask(task, scope, groupId, startedAtMs, batchInstanceId, batchCreationTime);
}

// -------------------------------------------------------------------- quota

function withTimeout(promise, ms, fallback) {
  return new Promise((resolve) => {
    let done = false;
    const finish = (value) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      resolve(value);
    };
    const timer = setTimeout(() => finish(fallback), ms);
    timer.unref?.();
    Promise.resolve(promise).then((value) => finish(value)).catch(() => finish(fallback));
  });
}

function familyForModel(model) {
  const m = String(model || '').toLowerCase();
  if (m.startsWith('claude') || m.startsWith('gpt')) return 'claude';
  if (m.startsWith('gemini')) return 'gemini';
  return '';
}

async function collectBatchQuota(tasks, engineMods) {
  const byEngine = new Map();
  for (const task of tasks) {
    if (!byEngine.has(task.engine)) byEngine.set(task.engine, []);
    byEngine.get(task.engine).push(task);
  }

  const jobs = [];
  for (const [engine, list] of byEngine) {
    const mod = engineMods.get(engine);
    if (!mod || typeof mod.getQuota !== 'function') continue;

    let args = { sessionId: '', verbose: false };
    if (engine === 'opencode') {
      // Only query when at least one task actually used an OpenCode Go model
      // (an omitted model falls back to the engine's opencode-go default).
      const usesGo = list.some((t) => !t.model || t.model.startsWith('opencode-go/'));
      if (!usesGo) continue;
    } else if (engine === 'agy') {
      const families = new Set();
      for (const t of list) {
        const fam = typeof mod.familyForModel === 'function' ? mod.familyForModel(t.model || '') : familyForModel(t.model);
        if (fam) families.add(fam);
      }
      args = { family: families.size === 1 ? [...families][0] : '' };
    }

    jobs.push(withTimeout((async () => {
      try {
        const quota = await mod.getQuota({ ...args, timeoutMs: QUOTA_TIMEOUT_MS });
        return quota && quota.summary ? `${engine}:${quota.summary}` : '';
      } catch {
        return '';
      }
    })(), QUOTA_TIMEOUT_MS, ''));
  }

  const parts = await Promise.all(jobs);
  return parts.filter(Boolean).join(';');
}

// -------------------------------------------------------------------- output

function headerDuration(ms) {
  return `${Math.max(0, Math.round(ms / 1000))}s`;
}

function taskLine(result) {
  const parts = [
    `- ${result.runId}`,
    result.status,
  ];
  if (result.errorKind) parts.push(`errorKind=${result.errorKind}`);
  parts.push(result.engine || 'unknown');
  parts.push(result.model || 'default');
  parts.push(`duration=${(Math.max(0, result.durationMs || 0) / 1000).toFixed(1)}s`);
  if (result.networkRetries > 0) parts.push(`retries=${result.networkRetries}`);
  if (Number.isFinite(result.toolCalls)) parts.push(`tools=${result.toolCalls}`);
  if (result.tokens) parts.push(`tokens=${result.tokens}`);
  parts.push(`out=${result.outFile || '(none)'}`);
  parts.push(`trace=${result.traceFile || '(none)'}`);
  return parts.join(' | ');
}

function fitText(text, maxChars, maxLines) {
  const raw = String(text ?? '').replace(/\r\n/g, '\n');
  const lines = raw.split('\n');
  const origChars = raw.length;
  const origLines = lines.length;
  const kept = [];
  let used = 0;
  for (const line of lines) {
    if (kept.length >= maxLines) break;
    const add = (kept.length === 0 ? 0 : 1) + line.length;
    if (used + add > maxChars) {
      if (kept.length === 0 && maxChars > 8) {
        kept.push(`${line.slice(0, Math.max(0, maxChars - 3))}...`);
      }
      return { text: kept.join('\n'), truncated: true, origChars, origLines };
    }
    kept.push(line);
    used += add;
  }
  return { text: kept.join('\n'), truncated: kept.length < lines.length, origChars, origLines };
}

function isFailed(result) {
  return result.status !== 'ok' && result.status !== 'cancelled';
}

// Group summary body. Every block is measured AFTER full rendering (header + body lines +
// optional `[truncated: ...]` footer + the `\n` separator) against the shared 4000-char /
// 80-line budget, so the emitted body can never exceed either limit and `inline=` always
// describes what was actually printed.
function buildBody(ordered) {
  const blocks = [];
  let budgetChars = GROUP_INLINE_MAX_CHARS;
  let budgetLines = GROUP_INLINE_MAX_LINES;

  const commit = (header, headerLongest, text, capChars, capLines, { bodyTruncatedByCap = false, origChars = 0, origLines = 0 } = {}) => {
    const sepChars = blocks.length > 0 ? 1 : 0;
    const sepLines = blocks.length > 0 ? 1 : 0;
    const availChars = Math.min(capChars, budgetChars - sepChars - headerLongest.length - 1);
    const availLines = Math.min(capLines, budgetLines - sepLines - 1);
    if (availChars < 24 || availLines < 1) return false;

    let fitted = fitText(text, availChars, availLines);
    if (!fitted.text.trim()) return false;

    const label = (!fitted.truncated && !bodyTruncatedByCap) ? 'full' : 'truncated';
    const hdr = typeof header === 'function' ? header(label) : header;
    // When the worker already clipped the snapshot, the true length comes from the IPC
    // counters — never from the pre-clipped inlineBody that fitText() is measuring.
    const sourceChars = bodyTruncatedByCap && Number.isFinite(origChars) && origChars > 0
      ? Math.max(origChars, fitted.origChars)
      : fitted.origChars;
    const sourceLines = bodyTruncatedByCap && Number.isFinite(origLines) && origLines > 0
      ? Math.max(origLines, fitted.origLines)
      : fitted.origLines;
    let note = fitted.truncated ? `[truncated: ${sourceChars} chars / ${sourceLines} lines]` : '';
    const compose = (body, noteText) => `${hdr}\n${body}${noteText ? `\n${noteText}` : ''}`;
    const fits = (blockText) => blockText.length + sepChars <= budgetChars
      && blockText.split('\n').length + sepLines <= budgetLines;

    let block = compose(fitted.text, note);
    if (!fits(block) && note) {
      // Preserve the truncation footer by refitting the body one line / note-length shorter.
      const inner = fitText(text, Math.max(24, availChars - note.length - 1), Math.max(1, availLines - 1));
      if (inner.text.trim()) {
        fitted = inner;
        block = compose(fitted.text, note);
      } else {
        note = '';
        block = compose(fitted.text, '');
      }
    }
    if (!fits(block)) return false;

    budgetChars -= block.length + sepChars;
    budgetLines -= block.split('\n').length + sepLines;
    blocks.push(block);
    return true;
  };

  const failed = ordered.filter(isFailed);
  for (let i = 0; i < failed.length; i++) {
    const remaining = failed.length - i;
    const capChars = Math.min(TASK_INLINE_MAX_CHARS, Math.max(200, Math.floor(budgetChars / remaining)));
    const capLines = Math.min(TASK_INLINE_MAX_LINES, Math.max(3, Math.floor(budgetLines / remaining)));
    const result = failed[i];
    let text = String(result.errorDetail || '').trim();
    if (!text) {
      text = readSafeTraceTail(result.traceFile, { engine: result.engine, maxLines: 8, maxBytes: 1200 });
    }
    if (!text) continue;
    const header = `[error-tail run=${result.runId}]`;
    commit(header, header, text, capChars, capLines);
  }

  const succeeded = ordered.filter((r) => r.status === 'ok');
  for (let i = 0; i < succeeded.length; i++) {
    const remaining = succeeded.length - i;
    if (budgetChars < 120 || budgetLines < 3) break;
    const capChars = Math.min(TASK_INLINE_MAX_CHARS, Math.max(120, Math.floor(budgetChars / remaining)));
    const capLines = Math.min(TASK_INLINE_MAX_LINES, Math.max(2, Math.floor(budgetLines / remaining)));
    if (capChars < 120 || capLines < 2) break;
    const result = succeeded[i];
    // Render ONLY the bounded snapshot the worker sent over IPC. Never re-read `outFile`:
    // another batch may already have reused/overwritten/deleted that path.
    const hasSnapshot = typeof result.inlineBody === 'string';
    const text = hasSnapshot ? result.inlineBody : String(result.finalTextPreview || '');
    if (!text.trim()) continue;
    const headerFor = (label) => `[result run=${result.runId} inline=${label}]`;
    commit(
      headerFor,
      headerFor('truncated'),
      text,
      capChars,
      capLines,
      {
        bodyTruncatedByCap: result.bodyTruncatedByCap === true || !hasSnapshot,
        origChars: Number.isFinite(result.finalTextChars) ? result.finalTextChars : 0,
        origLines: Number.isFinite(result.finalTextLines) ? result.finalTextLines : 0,
      }
    );
  }

  return blocks.join('\n');
}

// -------------------------------------------------------------------- main

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (!opts.manifest) {
    preflightError('--manifest is required.');
  }

  // Coordinator identity is captured at startup, outside any registry lock. Every reserved
  // run record and every worker spec carries it so a recycled `batchPid` can never fool a stale
  // worker into claiming an already-reclaimed reservation.
  let batchCreationTime = getProcessCreationTime(process.pid);
  if (process.platform === 'win32' && !batchCreationTime) {
    await delay(200);
    batchCreationTime = getProcessCreationTime(process.pid);
    if (!batchCreationTime) preflightError('Unable to verify batch coordinator creation time.');
  }

  let plan;
  try {
    plan = await buildPlan(opts, batchCreationTime);
  } catch (err) {
    preflightError(err?.message || String(err));
  }

  const { manifestPath, scope, groupId, concurrency, engineMods, records, planTasks, groupRecord } = plan;

  try {
    pruneOldRuns();
  } catch {}
  try {
    reserveRuns(records, {
      scope,
      groupRecord,
      extraProtectedInputPaths: [manifestPath],
    });
  } catch (err) {
    reserveError(err?.message || String(err));
  }

  const limit = concurrency > 0 ? concurrency : Math.max(1, planTasks.length);
  const results = new Map();
  let nextIndex = 0;
  let active = 0;

  await new Promise((resolveAll) => {
    let settledAll = false;
    const finishAll = () => {
      if (settledAll) return;
      settledAll = true;
      resolveAll();
    };
    const pump = () => {
      while (active < limit && nextIndex < planTasks.length) {
        const task = planTasks[nextIndex++];
        active += 1;
        launchTask(task, scope, groupId, groupRecord.batchInstanceId, groupRecord.batchCreationTime)
          .then((result) => {
            results.set(task.runId, result);
          })
          .catch((err) => {
            results.set(task.runId, normalizeResult({
              status: 'error',
              errorKind: 'batch_coordinator_error',
              errorDetail: String(err?.stack || err),
              engine: task.engine,
              model: task.model || 'default',
              outFile: task.outFile,
              traceFile: task.traceFile,
            }, task, Date.now()));
          })
          .finally(() => {
            active -= 1;
            pump();
          });
      }
      if (active === 0 && nextIndex >= planTasks.length) finishAll();
    };
    pump();
  });

  const ordered = planTasks.map((task) => results.get(task.runId) || normalizeResult({
    status: 'error',
    errorKind: 'missing_result',
    errorDetail: 'coordinator produced no result for this task',
    engine: task.engine,
    model: task.model || 'default',
    outFile: task.outFile,
    traceFile: task.traceFile,
  }, task, Date.now()));

  const counts = { total: ordered.length, ok: 0, failed: 0, cancelled: 0 };
  for (const result of ordered) {
    if (result.status === 'ok') counts.ok += 1;
    else if (result.status === 'cancelled') counts.cancelled += 1;
    else counts.failed += 1;
  }

  const endedAtMs = Date.now();
  const durationMs = Math.max(0, endedAtMs - (groupRecord.createdAtMs || endedAtMs));

  let quotaText = '';
  try {
    quotaText = await collectBatchQuota(planTasks, engineMods);
  } catch {
    quotaText = '';
  }

  const groupStatus = counts.failed > 0 ? 'error' : (counts.cancelled > 0 ? 'cancelled' : 'ok');
  try {
    updateGroup(groupId, {
      status: groupStatus,
      endedAtMs,
      durationMs,
      total: counts.total,
      ok: counts.ok,
      failed: counts.failed,
      cancelled: counts.cancelled,
      counts: { ...counts },
      ...(quotaText ? { quota: quotaText } : {}),
    }, scope);
  } catch {}

  // Defensive reconciliation: any member still marked active is settled from the result.
  for (const result of ordered) {
    const latest = readRun(result.runId, scope);
    if (!latest || isTerminalStatus(latest.status)) continue;
    const status = result.status === 'ok'
      ? 'ok'
      : (result.status === 'cancelled' ? 'cancelled' : 'error');
    try {
      updateRun(result.runId, {
        status,
        errorKind: result.errorKind || (status === 'ok' ? '' : 'batch_settle'),
        exitCode: Number.isFinite(result.exitCode) ? result.exitCode : (status === 'ok' ? 0 : 1),
        durationMs: Number.isFinite(result.durationMs) ? result.durationMs : durationMs,
        endedAtMs,
      }, scope);
    } catch {}
  }

  const lines = [];
  const headerParts = [
    `[dispatch-batch] group=${groupId}`,
    `total=${counts.total}`,
    `ok=${counts.ok}`,
    `failed=${counts.failed}`,
    `cancelled=${counts.cancelled}`,
    `duration=${headerDuration(durationMs)}`,
  ];
  if (quotaText) headerParts.push(`[quota=${quotaText}]`);
  lines.push(headerParts.join(' | '));

  for (const result of ordered) lines.push(taskLine(result));

  if (!opts.quiet) {
    const body = buildBody(ordered);
    if (body) lines.push(body);
  }

  process.stdout.write(`${lines.join('\n')}\n`);

  const exitCode = counts.failed > 0 ? 1 : (counts.cancelled > 0 ? 130 : 0);
  process.exitCode = exitCode;
  // Safety net: never let a stray handle keep the coordinator alive after the summary.
  const bail = setTimeout(() => process.exit(exitCode), 3000);
  bail.unref?.();
}

const isDirectRun = process.argv[1] && path.resolve(process.argv[1]) === path.resolve(fileURLToPath(import.meta.url));
if (isDirectRun) {
  main().catch((err) => {
    process.stderr.write(`[dispatch-batch] fatal: ${err?.stack || err}\n`);
    process.exit(1);
  });
}

export { buildBody };
