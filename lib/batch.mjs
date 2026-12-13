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
import { defaultTracePath, modelFields, displayModel, buildTerminalPatch, persistTerminal } from './dispatch.mjs';
import { renderInlineSnapshot, truncationNote, safeSuffix } from './inline.mjs';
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
  NON_TERMINAL_STATUSES,
  reserveRuns,
  resolveScope,
  sanitizeEngineName,
  sanitizeGroupId,
  sanitizeRunId,
  updateGroup,
} from './runs.mjs';

const LIB_DIR = path.dirname(fileURLToPath(import.meta.url));
const ENGINES_DIR = path.join(LIB_DIR, 'engines');
const DISPATCH_PATH = path.join(LIB_DIR, 'dispatch.mjs');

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
      ...modelFields(engine, merged.model?.trim() || engineMod.DEFAULT_MODEL, merged.effort),
      networkRetries: 0,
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
      batchInstanceId,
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

function normalizeResult(result, task, startedAtMs) {
  return {
    runId: task.runId, engine: task.engine,
    ...buildTerminalPatch({ ...task, startedAtMs, ...result, engine: task.engine }),
  };
}

function resultFromRecord(record, task, startedAtMs) {
  return normalizeResult(record, task, record.startedAtMs ?? (record.endedAtMs != null
    ? record.endedAtMs - (record.durationMs || 0) : startedAtMs));
}

// Worker crashes and pre-launch cancellations use the same recovery path as lost writes.
function reconcileResult(result, scope, batchInstanceId) {
  const cur = readRun(result.runId, scope);
  if (!cur || (cur.batchInstanceId || '') !== batchInstanceId) {
    throw new Error(`Missing or re-owned run: ${result.runId}`);
  }
  const terminationFailed = cur.terminationFailed === true || result.terminationFailed === true;
  const curChildAlive = cur.childPid > 0 && isPidAliveFast(cur.childPid)
    && (!cur.childCreationTime || getProcessCreationTime(cur.childPid) === cur.childCreationTime);
  const childChanged = result.childPid > 0 && (cur.childPid !== result.childPid
    || (Boolean(result.childCreationTime) && cur.childCreationTime !== result.childCreationTime));
  const recoveredChild = result.terminationFailed === true && result.childPid > 0 && (
    !cur.childPid
    || (cur.childPid === result.childPid && !cur.childCreationTime && Boolean(result.childCreationTime))
    || (childChanged && !curChildAlive)
  );
  const upgrade = terminationFailed && (recoveredChild || !cur.terminationFailed || cur.status !== 'error'
    || cur.errorKind !== 'termination_failed');
  if (isTerminalStatus(cur.status) && !upgrade) return cur;
  const source = cur.terminationFailed && isTerminalStatus(cur.status) ? cur : result;
  const patch = buildTerminalPatch({ ...source, terminationFailed,
    ...(recoveredChild ? { childPid: result.childPid, childCreationTime: result.childCreationTime } : {}),
  });
  try {
    return persistTerminal(result.runId, patch, scope, batchInstanceId,
      patch.terminationFailed ? undefined : NON_TERMINAL_STATUSES);
  } catch (err) {
    // A concurrent supervisor may already have committed a terminal outcome.
    const latest = readRun(result.runId, scope);
    if (latest && (latest.batchInstanceId || '') === batchInstanceId && isTerminalStatus(latest.status)
        && (!patch.terminationFailed || latest.terminationFailed)
        && (!recoveredChild || (latest.childPid === result.childPid
          && (!result.childCreationTime || latest.childCreationTime === result.childCreationTime)))) return latest;
    throw err;
  }
}

function settleCancelledBeforeLaunch(task, scope, record, startedAtMs) {
  const result = normalizeResult({ ...record, status: 'cancelled', errorKind: 'cancelled',
    errorHint: 'cancelled before harness spawn', exitCode: 130, endedAtMs: startedAtMs }, task, startedAtMs);
  return resultFromRecord(reconcileResult(result, scope, task.batchInstanceId), task, startedAtMs);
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
  if (!childAlive && latest && isTerminalStatus(latest.status)) return resultFromRecord(latest, task, startedAtMs);
  const cancelled = groupNow?.cancelRequested || ['cancel_requested', 'cancelled'].includes(latest?.status);
  const fields = childAlive ? {
    status: 'error', terminationFailed: true,
    errorHint: cancelled ? 'cancelled but the harness child is still alive' : 'worker exited but harness child is still alive',
    errorDetail: `${reason}\nharness child pid=${childPid} is still alive; NOT killed (terminationFailed=true)`,
  } : cancelled ? {
    status: 'cancelled', errorKind: 'cancelled', errorHint: 'cancelled while worker exited', exitCode: 130,
  } : {
    status: 'error', errorKind: 'process_crash', errorHint: 'worker exited without a done message', errorDetail: reason,
  };
  const result = normalizeResult({ ...latest, ...fields, startedAtMs, endedAtMs: Date.now() }, task, startedAtMs);
  try {
    return resultFromRecord(reconcileResult(result, scope, task.batchInstanceId ?? latest?.batchInstanceId ?? ''), task, startedAtMs);
  } catch (err) {
    console.error(`[dispatch-batch] recovery pending: ${err.message}`);
    return result;
  }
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
      if (payload.persistenceError) {
        console.error(`[dispatch-batch] run=${task.runId} worker persistence failed: ${payload.persistenceError}`);
      }
      if (payload.persistenceError || payload.terminationFailed) {
        try {
          const saved = reconcileResult(normalizeResult(payload, task, startedAtMs), scope, batchInstanceId);
          payload = resultFromRecord(saved, task, startedAtMs);
        } catch (err) {
          console.error(`[dispatch-batch] recovery pending: ${err.message}`);
        }
      }
      finish(payload);
    });
    child.once('error', (err) => {
      if (!child.pid) void crash(`worker error event: ${err?.message || err}`);
    });
    child.once('exit', (code, signal) => {
      if (finished) return;
      // Give an in-flight IPC 'done' message a chance to land before declaring a crash.
      setTimeout(() => {
        if (finished) return;
        void crash(`worker exited without done (code=${code}${signal ? `, signal=${signal}` : ''})`);
      }, 300);
    });
    // IPC can close during parsing or retry backoff. Only exit proves the worker stopped.
    const startFailed = () => {
      if (child.connected) child.disconnect();
    };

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
        if (err) startFailed();
      });
    } catch (err) {
      startFailed();
    }
  });
}

async function launchTask(task, scope, groupId, batchInstanceId, batchCreationTime) {
  const startedAtMs = Date.now();
  const groupNow = readGroup(groupId, scope);
  const record = readRun(task.runId, scope);
  if (!record) {
    return normalizeResult({ errorKind: 'run_not_found',
      errorHint: 'Reservation disappeared' }, task, startedAtMs);
  }
  if (isTerminalStatus(record.status)) {
    return resultFromRecord(record, task, startedAtMs);
  }
  if (groupNow?.cancelRequested === true || record.status === 'cancelled' || record.status === 'cancel_requested') {
    return settleCancelledBeforeLaunch(task, scope, record, startedAtMs);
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
  if (result.verdict) parts.push(`verdict=${result.verdict}`);
  if (result.errorKind) parts.push(`errorKind=${result.errorKind}`);
  parts.push(result.engine || 'unknown');
  parts.push(displayModel(result));
  parts.push(`duration=${(Math.max(0, result.durationMs || 0) / 1000).toFixed(1)}s`);
  if (result.networkRetries > 0) parts.push(`retries=${result.networkRetries}`);
  if (Number.isFinite(result.toolCalls)) parts.push(`tools=${result.toolCalls}`);
  if (result.sandbox) parts.push(`sandbox=${result.sandbox}`);
  if (result.readPolicy === 'advisory') parts.push('readPolicy=advisory');
  if (result.tokens) parts.push(`tokens=${result.tokens}`);
  parts.push(`out=${result.outFile || '(none)'}`);
  parts.push(`trace=${result.traceFile || '(none)'}`);
  return parts.join(' | ');
}

export function groupBudget(n) {
  return {
    maxChars: Math.min(12000, Math.max(4000, 1600 * n)),
    maxLines: Math.min(240, Math.max(80, 32 * n)),
  };
}

function renderBlock(result, chars, lines) {
  if (result.status !== 'ok') {
    const header = `[error-tail run=${result.runId}]\n`;
    const tail = safeSuffix(result.errorTail || '', Math.min(1200, chars) - header.length,
      Math.min(20, lines) - 1).trimStart();
    return tail ? header + tail : '';
  }
  const header = label => `[result run=${result.runId} inline=${label}]\n`;
  if (!result.bodyTruncatedByCap && result.inlineBody
      && result.inlineBody.length + header('full').length <= chars
      && result.inlineBody.split('\n').length + 1 <= lines) {
    return header('full') + result.inlineBody;
  }
  const footer = '\n' + truncationNote(result);
  const label = result.inlineKind === 'summary' ? 'summary' : 'truncated';
  const fit = name => renderInlineSnapshot(result, {
    maxChars: chars - header(name).length - footer.length, maxLines: lines - 2,
  });
  let rendered = fit(label);
  if (rendered.label !== label) rendered = fit(rendered.label);
  return rendered.text ? header(rendered.label) + rendered.text + footer : '';
}

// One newline joins two blocks. Their individual line counts already include both boundary lines.
function buildBody(ordered) {
  const active = ordered.filter(r => r.status !== 'cancelled');
  let { maxChars, maxLines } = groupBudget(active.length);
  const rank = r => r.status !== 'ok' ? 0 : r.inlineKind === 'summary' ? 2
    : r.inlineKind === 'head-tail' ? 3 : 1;
  active.sort((a, b) => rank(a) - rank(b) || (rank(a) === 1
    ? Math.max(a.finalTextChars, a.finalTextLines * 50) - Math.max(b.finalTextChars, b.finalTextLines * 50) : 0));
  const blocks = [];
  for (const [i, result] of active.entries()) {
    const remaining = active.length - i;
    const sep = blocks.length ? 1 : 0;
    const block = renderBlock(result, Math.floor(maxChars / remaining) - sep, Math.floor(maxLines / remaining));
    if (!block) continue;
    blocks.push(block);
    maxChars -= block.length + sep;
    maxLines -= block.split('\n').length;
  }
  return blocks.join('\n');
}

export function finalizeGroup(results, groupRecord, scope, timing) {
  const { groupId, batchInstanceId } = groupRecord;
  for (const result of results) reconcileResult(result, scope, batchInstanceId);

  const ordered = results.map(result => {
    const run = readRun(result.runId, scope);
    if (!run || run.batchInstanceId !== batchInstanceId || !isTerminalStatus(run.status)) {
      throw new Error(`Unsettled group member: ${result.runId}`);
    }
    return resultFromRecord(run, result, result.startedAtMs);
  });
  const counts = { total: ordered.length, ok: 0, failed: 0, cancelled: 0 };
  for (const { status } of ordered) counts[status === 'ok' || status === 'cancelled' ? status : 'failed']++;
  const status = counts.failed ? 'error' : counts.cancelled ? 'cancelled' : 'ok';
  const saved = updateGroup(groupId, { ...timing, status, ...counts, counts }, scope, {
    validate(group) {
      if (group.batchInstanceId !== batchInstanceId || group.runIds.length !== ordered.length) {
        throw new Error(`Group ownership or membership changed: ${groupId}`);
      }
      for (const [i, result] of ordered.entries()) {
        const current = readRun(result.runId, scope);
        if (group.runIds[i] !== result.runId || current?.batchInstanceId !== batchInstanceId
            || current.status !== result.status || !!current.terminationFailed !== result.terminationFailed) {
          throw new Error(`Group member changed during finalization: ${result.runId}`);
        }
      }
    },
  });
  if (!saved) throw new Error(`Group disappeared: ${groupId}`);
  return { ordered, counts };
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

  const received = planTasks.map((task) => results.get(task.runId) || normalizeResult({
    status: 'error',
    errorKind: 'missing_result',
    errorDetail: 'coordinator produced no result for this task',
    engine: task.engine,
    model: task.model || 'default',
    outFile: task.outFile,
    traceFile: task.traceFile,
  }, task, Date.now()));

  const endedAtMs = Date.now();
  const durationMs = Math.max(0, endedAtMs - (groupRecord.createdAtMs || endedAtMs));

  let quotaText = '';
  try {
    quotaText = await collectBatchQuota(planTasks, engineMods);
  } catch {
    quotaText = '';
  }

  const { ordered, counts } = finalizeGroup(received, groupRecord, scope, {
    endedAtMs, durationMs, ...(quotaText ? { quota: quotaText } : {}),
  });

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
