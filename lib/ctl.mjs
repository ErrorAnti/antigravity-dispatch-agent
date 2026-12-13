// dispatch-lib/ctl.mjs — Unified control entrypoint for dispatch-agent runs:
// runs | pulse | ask | cancel | quota | check | stats | wait.
import { bucketKey, durationStats, estimateRemaining } from './stats.mjs';
import { spawn } from 'node:child_process';
import { renderInlineSnapshot, safeSuffix } from './inline.mjs';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { buildTerminalPatch, killProcessTreeAsync, readTailLines, spawnToFiles } from './dispatch.mjs';
import {
  groupFilePath,
  runFilePath,
  checkProcessIdentity,
  enrichRunPulse,
  formatDuration,
  formatPulseLine,
  formatRunsSummary,
  isActiveStatus,
  isPidAliveFast,
  isTerminalStatus,
  listRuns,
  listScopes,
  readGroup,
  readRun,
  readSafeTraceTail,
  resolveScope,
  sanitizeEngineName,
  sanitizeGroupId,
  sanitizeRunId,
  updateGroup,
  updateRun,
  updateRunCas,
} from './runs.mjs';

const DEFAULT_CHECK_QUESTION = '当前到了哪里？是否遇到了什么困难，有没有卡住？还剩下什么？简单回答。';
const CHECK_BATCH_NOTE_RUNNING = '[batch-note] The notification deadline was reached. Running tasks were NOT killed. If progress is normal and you have no independent work, stop calling tools and wait for the completion wakeup. Cancel only confirmed stuck tasks. For future batches, consider smaller tasks or a longer notification interval.';
const CHECK_BATCH_NOTE_DONE = '[batch-note] All tasks in this group have already finished; no ask was needed.';

function parseArgs(argv) {
  const opts = {
    action: '',
    runId: '',
    group: '',
    scope: '',
    engine: '',
    sessionId: '',
    question: '',
    questionFile: '',
    model: '',
    effort: '',
    cwd: process.cwd(),
    afterDone: 0,
    alphaSec: 300,
    mode: '',
    any: false,
    runningOnly: false,
    allScopes: false,
    noAsk: false,
    askTimeoutSec: 45,
    checkConcurrency: 4,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i] ?? '';
    switch (a) {
      case '--action': opts.action = next().toLowerCase(); break;
      case '--run-id': opts.runId = next(); break;
      case '--group': opts.group = next(); break;
      case '--scope': opts.scope = next(); break;
      case '--engine': opts.engine = next().toLowerCase(); break;
      case '--session-id': opts.sessionId = next(); break;
      case '--question': opts.question = next(); break;
      case '--question-file': opts.questionFile = next(); break;
      case '--model': opts.model = next(); break;
      case '--effort': opts.effort = next(); break;
      case '--cwd': opts.cwd = next(); break;
      case '--timeout-sec': opts.timeoutSec = Number(next().trim() || NaN); break;
      case '--after-done': opts.afterDone = Number(next().trim() || NaN); break;
      case '--alpha-sec': opts.alphaSec = Number(next().trim() || NaN); break;
      case '--mode': opts.mode = next().trim().toLowerCase(); break;
      case '--any': opts.any = true; break;
      case '--running-only': opts.runningOnly = true; break;
      case '--all': opts.allScopes = true; break;
      case '--no-ask': opts.noAsk = true; break;
      case '--ask-timeout-sec': {
        const v = Number(next());
        opts.askTimeoutSec = Number.isFinite(v) && v > 0 ? Math.floor(v) : 45;
        break;
      }
      case '--check-concurrency': {
        const v = Number(next());
        opts.checkConcurrency = Number.isFinite(v) && v > 0 ? Math.floor(v) : 4;
        break;
      }
      default: break;
    }
  }
  if (opts.action === 'wait') opts.timeoutSec ??= 1800;
  else if (!Number.isFinite(opts.timeoutSec) || opts.timeoutSec <= 0) opts.timeoutSec = 120;
  return opts;
}

function printAvailableRunsHint(scope) {
  const all = listRuns({ scope });
  const runningText = formatRunsSummary(all, { runningOnly: true });
  process.stdout.write(`\n[running-subagents scope=${scope}]\n${runningText}\n`);
  const recentFinished = all
    .map(enrichRunPulse)
    .filter((r) => r && !r.alive)
    .slice(0, 5);
  if (recentFinished.length > 0) {
    process.stdout.write('\n[recent-finished]\n' + formatRunsSummary(recentFinished, { runningOnly: false, limit: 5 }) + '\n');
  }
}

function resolveTarget(opts, scope, { allowDetachedSession = false } = {}) {
  if (opts.runId) {
    let cleanId;
    try {
      cleanId = sanitizeRunId(opts.runId);
    } catch (err) {
      process.stdout.write(`[ctl] status=error | code=INVALID_RUN_ID | detail=${err.message}\n`);
      printAvailableRunsHint(scope);
      process.exit(2);
    }
    const rec = readRun(cleanId, scope);
    if (!rec) {
      process.stdout.write(`[ctl] status=error | code=RUN_NOT_FOUND | scope=${scope} | runId=${cleanId}\n`);
      printAvailableRunsHint(scope);
      process.exit(2);
    }
    return { run: rec, scope: rec.scope || scope, engine: rec.engine, sessionId: rec.sessionId || '', cwd: rec.cwd || opts.cwd };
  }

  if (opts.engine && opts.sessionId) {
    const matches = listRuns({ scope }).filter((r) => r.engine === opts.engine && r.sessionId === opts.sessionId);
    if (matches.length > 1) {
      process.stdout.write(`[ctl] status=error | code=AMBIGUOUS_RUN | engine=${opts.engine} | session=${opts.sessionId} | matches=${matches.length}\n`);
      process.stdout.write(formatRunsSummary(matches, { runningOnly: false }) + '\n');
      process.exit(2);
    }
    if (matches.length === 1) {
      const rec = matches[0];
      return { run: rec, scope: rec.scope || scope, engine: rec.engine, sessionId: rec.sessionId, cwd: rec.cwd || opts.cwd };
    }
    if (allowDetachedSession) {
      return { run: null, scope, engine: opts.engine, sessionId: opts.sessionId, cwd: opts.cwd };
    }
    process.stdout.write(`[ctl] status=error | code=RUN_NOT_FOUND | scope=${scope} | engine=${opts.engine} | session=${opts.sessionId}\n`);
    printAvailableRunsHint(scope);
    process.exit(2);
  }

  process.stdout.write('[ctl] status=error | code=RUN_ID_REQUIRED | detail=Specify -RunId <id> (or -Engine <e> -SessionId <sid>). Implicit auto-selection is disabled.\n');
  printAvailableRunsHint(scope);
  process.exit(2);
}

async function loadEngine(engineName) {
  const safeName = sanitizeEngineName(engineName);
  const enginesDir = path.join(path.dirname(fileURLToPath(import.meta.url)), 'engines');
  const engineFile = path.join(enginesDir, `${safeName}.mjs`);
  if (!fs.existsSync(engineFile)) {
    throw new Error(`Unknown engine "${safeName}"`);
  }
  return import(pathToFileURL(engineFile).href);
}

// The standalone `[Live Trace Tail]` header is part of the engine contract
// (`agy.mjs` keys its trace-presence check on it), so it must be a line of its own.
function buildAskPrompt(question, traceTail) {
  const parts = [
    '[Side Question — Strictly Read-Only]',
    'You are answering a side status/context question on a forked snapshot of an agent session.',
    'HARD RULES:',
    '- Do NOT run any shell commands, tools, searches, or file edits.',
    '- Answer directly, concisely, and factually from the existing session context and the live trace tail below.',
    '- If something is not yet known or still in progress, say so explicitly.',
    '',
    `Question: ${question}`,
  ];
  if (traceTail) {
    parts.push('', '[Live Trace Tail]', '```', traceTail, '```');
  }
  return parts.join('\n') + '\n';
}

// -------------------------------------------------------------------- structured helpers
// askOne / cancelOne NEVER call process.exit(); they return structured result objects so the
// group-level flows can aggregate many tasks without aborting midway.

async function askOne(target, opts = {}) {
  const run = target?.run || null;
  const engineName = target?.engine || run?.engine || '';
  const base = {
    ok: false,
    status: 'ask_failed',
    engine: engineName,
    sessionId: target?.sessionId || run?.sessionId || '',
    pulse: null,
    pulseLine: '',
    traceTail: '',
    answer: '',
    model: '',
    durationMs: 0,
    errorDetail: '',
    exitCode: 1,
  };

  let engineMod;
  try {
    engineMod = await loadEngine(engineName);
  } catch (err) {
    return {
      ...base,
      status: 'ask_unsupported',
      errorDetail: `Unknown engine "${engineName}": ${err.message}`,
      exitCode: 2,
    };
  }

  let pulse = run ? enrichRunPulse(run) : null;
  let sessionId = base.sessionId;
  if (!sessionId && pulse?.traceFile && typeof engineMod.extractSessionId === 'function') {
    try { sessionId = engineMod.extractSessionId(pulse.traceFile) || ''; } catch {}
    if (sessionId) {
      pulse = { ...pulse, sessionId };
      if (opts.persistSessionId !== false && pulse.runId) {
        try { updateRun(pulse.runId, { sessionId }, target.scope || run?.scope || ''); } catch {}
      }
    }
  }

  const pulseLine = pulse
    ? formatPulseLine(pulse)
    : `[ask-pulse] detached=true | engine=${engineName} | session=${sessionId || '(pending)'}`;
  const traceTail = pulse?.traceFile
    ? readSafeTraceTail(pulse.traceFile, { engine: engineName, maxLines: 15, maxBytes: 2048 })
    : '';

  if (!sessionId) {
    const alive = Boolean(pulse?.alive);
    return {
      ...base,
      status: alive ? 'session_pending' : 'session_unavailable',
      pulse,
      pulseLine,
      traceTail,
      sessionId: '',
      errorDetail: alive
        ? 'Session ID has not been flushed yet; retry in a few seconds.'
        : 'Run already ended without a persisted session ID.',
      exitCode: alive ? 0 : 1,
    };
  }

  if (typeof engineMod.ask !== 'function') {
    return {
      ...base,
      status: 'ask_unsupported',
      pulse,
      pulseLine,
      traceTail,
      sessionId,
      errorDetail: `Engine "${engineName}" does not expose ask().`,
      exitCode: 2,
    };
  }

  const askPrompt = buildAskPrompt(opts.question || '', traceTail);
  if (typeof opts.onPulse === 'function') {
    try { opts.onPulse({ pulse, pulseLine, traceTail, sessionId }); } catch {}
  }
  // Wire the abort signal into EVERY engine's temporary ask child without touching each
  // engine module: the wrapper only ever kills this ask's own PID (never the target task).
  const abortableSpawn = opts.signal
    ? (bin, args, spawnOpts = {}) => spawnToFiles(bin, args, { ...spawnOpts, signal: opts.signal })
    : spawnToFiles;
  let res;
  try {
    res = await engineMod.ask({
      sessionId,
      cwd: target.cwd || run?.cwd || process.cwd(),
      model: opts.model || '',
      effort: opts.effort || '',
      timeoutSec: opts.timeoutSec || 120,
      traceTail,
      askPrompt,
      spawnToFiles: abortableSpawn,
      readTailLines,
      signal: opts.signal || null,
    });
  } catch (err) {
    return {
      ...base,
      status: 'ask_failed',
      pulse,
      pulseLine,
      traceTail,
      sessionId,
      errorDetail: String(err?.stack || err),
      exitCode: 1,
    };
  }

  const answer = typeof res?.answer === 'string' ? res.answer.trim() : '';
  const ok = res?.status === 'ok' && answer.length > 0;
  return {
    ...base,
    ok,
    status: res?.status || (ok ? 'ok' : 'ask_failed'),
    model: res?.model || '',
    durationMs: Number.isFinite(res?.durationMs) ? res.durationMs : 0,
    pulse,
    pulseLine,
    traceTail,
    sessionId,
    answer,
    errorDetail: res?.errorDetail || '',
    exitCode: ok ? 0 : (Number.isFinite(res?.exitCode) && res.exitCode > 0 ? res.exitCode : 1),
  };
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// A terminal status may only be written by `cancel` once BOTH the harness child AND the
// worker supervisor are provably gone. While the supervisor is still alive it may be parsing
// the trace / writing outFile / persisting its own terminal status, and its output paths must
// stay reserved. Returns a finished cancel outcome, or null when it is safe to write terminal.
async function waitForSupervisorFinalize(runId, scopeUse, supervisorPid, waitMs = 3000) {
  const until = Date.now() + Math.max(0, waitMs);
  for (;;) {
    const fresh = readRun(runId, scopeUse);
    if (fresh && isTerminalStatus(fresh.status)) {
      return { finalized: true, alive: isPidAliveFast(supervisorPid), run: fresh };
    }
    if (!isPidAliveFast(supervisorPid)) return { finalized: false, alive: false, run: fresh };
    if (Date.now() >= until) return { finalized: false, alive: true, run: fresh };
    await sleep(150);
  }
}

async function cancelOne(run, scope, attempt = 0) {
  const runId = run?.runId || '';
  const base = { runId, pid: 0, terminated: false, terminationFailed: false, detail: '', status: '' };
  if (!runId) return { ...base, outcome: 'run_not_found', detail: 'missing runId' };
  if (attempt > 4) return { ...base, outcome: 'identity_unverified', detail: 'run state kept changing during cancel' };

  const scopeUse = run.scope || scope;
  const current = readRun(runId, scopeUse) || run;
  const status = current.status || '';

  if (isTerminalStatus(status)) {
    return { ...base, outcome: 'already_stopped', status, detail: `already ${status}` };
  }

  if (status === 'queued' || status === 'reserved') {
    // Atomic CAS: only a still-queued/reserved record may be cancelled outright. If the
    // worker claimed it first, fall through to the live-process path instead of reporting
    // a fake cancellation while the harness is actually about to run.
    const cas = updateRunCas(runId, buildTerminalPatch({
      ...current,
      status: 'cancelled',
      errorKind: 'cancelled',
      errorHint: 'cancelled before harness spawn',
      exitCode: 130,
      durationMs: 0,
      endedAtMs: Date.now(),
    }), scopeUse, {
      allowedCurrentStatuses: ['queued', 'reserved'],
      ...(current.batchInstanceId ? { expectedBatchInstanceId: current.batchInstanceId } : {}),
    });
    if (cas.updated) {
      return { ...base, outcome: 'cancelled_before_start', terminated: true, status: 'cancelled' };
    }
    const afterCas = cas.run || readRun(runId, scopeUse);
    if (!afterCas) return { ...base, outcome: 'run_not_found', detail: 'run disappeared during cancel' };
    return cancelOne(afterCas, scopeUse, attempt + 1);
  }

  if (status === 'finishing') {
    const deadline = Date.now() + 3000;
    while (Date.now() < deadline) {
      await sleep(150);
      const fresh = readRun(runId, scopeUse);
      if (fresh && isTerminalStatus(fresh.status)) {
        return { ...base, outcome: 'already_stopped', status: fresh.status, detail: 'finished while cancelling' };
      }
    }
    return {
      ...base,
      outcome: 'finishing',
      detail: 'harness already exited; worker still finalizing; retry shortly',
    };
  }

  // starting / running / cancel_requested: NEVER fall back to batchPid.
  // Transition to cancel_requested with a CAS first; a task that finished between our
  // read and this update must NOT be killed (its PID may already be reused).
  const cas = updateRunCas(runId, { status: 'cancel_requested', cancelRequestedAtMs: Date.now() }, scopeUse, {
    allowedCurrentStatuses: ['starting', 'running', 'cancel_requested'],
  });
  if (!cas.updated) {
    const after = cas.run || readRun(runId, scopeUse);
    if (!after) return { ...base, outcome: 'run_not_found', detail: 'run disappeared during cancel' };
    if (isTerminalStatus(after.status)) {
      return { ...base, outcome: 'already_stopped', status: after.status, detail: `already ${after.status}` };
    }
    return cancelOne(after, scopeUse, attempt + 1);
  }

  const confirmed = cas.run;
  const pid = Number(confirmed.childPid) || Number(confirmed.supervisorPid) || 0;
  if (pid <= 0) {
    return { ...base, outcome: 'no_target_pid', detail: 'no childPid/supervisorPid recorded' };
  }
  const expectedCreation = confirmed.childPid
    ? (confirmed.childCreationTime || '')
    : (confirmed.supervisorCreationTime || '');
  // Re-verify AFTER the CAS so a stale PID from the earlier read can never be killed.
  const identity = checkProcessIdentity(pid, expectedCreation);

  // The worker supervisor (forked `dispatch.mjs --worker`) may still be alive after the
  // harness child exits: it parses the trace, writes outFile, and persists the terminal
  // status. Terminalizing the record from here would drop path protection mid-write.
  const supervisorPid = Number(confirmed.supervisorPid) || 0;
  const trackedSupervisor = supervisorPid > 0 && supervisorPid !== pid ? supervisorPid : 0;
  const guardAgainstLiveSupervisor = async (detailWhenFinishing) => {
    if (trackedSupervisor <= 0) return null;
    if (!isPidAliveFast(trackedSupervisor)) {
      const fresh = readRun(runId, scopeUse);
      if (fresh && isTerminalStatus(fresh.status)) {
        return { ...base, pid, outcome: 'already_stopped', status: fresh.status, detail: `worker finalized as ${fresh.status}` };
      }
      return null;
    }
    const sup = await waitForSupervisorFinalize(runId, scopeUse, trackedSupervisor);
    if (sup.finalized) {
      return { ...base, pid, outcome: 'already_stopped', status: sup.run.status, detail: `worker finalized as ${sup.run.status}` };
    }
    if (sup.alive) {
      // Keep cancel_requested: path protection must stay active until the worker is done.
      return {
        ...base,
        pid,
        outcome: 'finishing',
        status: 'finishing',
        terminated: false,
        detail: detailWhenFinishing,
      };
    }
    const fresh = sup.run || readRun(runId, scopeUse);
    if (fresh && isTerminalStatus(fresh.status)) {
      return { ...base, pid, outcome: 'already_stopped', status: fresh.status, detail: `worker finalized as ${fresh.status}` };
    }
    return null;
  };

  if (identity === 'exited') {
    const guarded = await guardAgainstLiveSupervisor('harness already exited; worker supervisor is still finalizing');
    if (guarded) return guarded;
    updateRun(runId, {
      status: 'exited_unexpectedly',
      errorKind: 'exited_unexpectedly',
      endedAtMs: Date.now(),
    }, scopeUse);
    return { ...base, pid, outcome: 'already_exited', detail: 'process already exited' };
  }
  if (identity === 'mismatch') {
    const guarded = await guardAgainstLiveSupervisor('harness pid was reused; worker supervisor is still finalizing');
    if (guarded) return guarded;
    updateRun(runId, {
      status: 'exited_unexpectedly',
      errorKind: 'pid_reused',
      endedAtMs: Date.now(),
    }, scopeUse);
    return { ...base, pid, outcome: 'pid_reused_refused', detail: 'pid creation time mismatch' };
  }
  if (identity === 'unknown') {
    return { ...base, pid, outcome: 'identity_unverified', detail: 'could not verify process creation time; refused to kill' };
  }

  // Non-blocking kill: `cancel` must never stall its event loop while several targets die.
  const kill = await killProcessTreeAsync(pid);
  const deadline = Date.now() + 3000;
  while (Date.now() < deadline && isPidAliveFast(pid)) {
    await sleep(150);
  }
  const alive = isPidAliveFast(pid);
  if (alive) {
    try {
      updateRun(runId, {
        terminationFailed: true,
        errorKind: 'termination_failed',
        errorHint: `process ${pid} is still alive after kill request`,
        endedAtMs: Date.now(),
      }, scopeUse);
    } catch {}
    return {
      ...base,
      pid,
      outcome: 'termination_failed',
      terminationFailed: true,
      detail: `kill requested but pid=${pid} is still alive`,
    };
  }

  const guarded = await guardAgainstLiveSupervisor('harness exited; worker supervisor is still finalizing');
  if (guarded) return guarded;

  updateRun(runId, {
    status: 'cancelled',
    errorKind: 'cancelled',
    errorHint: 'cancelled by dispatch-ctl',
    exitCode: 130,
    endedAtMs: Date.now(),
    ...(kill.terminated === false ? { terminationFailed: true } : {}),
  }, scopeUse);
  return {
    ...base,
    pid,
    outcome: 'terminated',
    terminated: true,
    terminationFailed: kill.terminated === false,
    status: 'cancelled',
    detail: kill.terminated === false ? 'kill reported failure but pid is verifiably gone' : '',
  };
}

// -------------------------------------------------------------------- group helpers

function collectGroupRuns(groupId, scope) {
  const group = readGroup(groupId, scope);
  const members = listRuns({ scope }).filter((r) => r.group === groupId);
  const byId = new Map(members.map((r) => [r.runId, r]));
  const runs = [];
  const seen = new Set();
  const ids = Array.isArray(group?.runIds) ? group.runIds : [];
  for (const id of ids) {
    if (seen.has(id)) continue;
    seen.add(id);
    const rec = byId.get(id) || readRun(id, scope);
    if (rec && rec.group === groupId) runs.push(rec);
  }
  for (const rec of members) {
    if (seen.has(rec.runId)) continue;
    seen.add(rec.runId);
    runs.push(rec);
  }
  return { group, runs };
}

// -------------------------------------------------------------------- actions

async function handleRuns(opts, scope) {
  if (opts.group) {
    const { group, runs } = collectGroupRuns(opts.group, scope);
    if (!group && runs.length === 0) {
      process.stdout.write(`[ctl] status=error | code=GROUP_NOT_FOUND | scope=${scope} | group=${opts.group}\n`);
      process.exit(2);
    }
    const running = runs.map(enrichRunPulse).filter((r) => r && r.alive);
    process.stdout.write(`[ctl] action=runs | scope=${scope} | group=${opts.group} | running=${running.length} | total=${runs.length}\n`);
    process.stdout.write(formatRunsSummary(runs, { runningOnly: opts.runningOnly, limit: Math.max(runs.length, 1) }) + '\n');
    return;
  }

  const all = listRuns({ scope, allScopes: opts.allScopes });
  const running = all.map(enrichRunPulse).filter((r) => r && r.alive);
  const scopeTag = opts.allScopes ? 'all' : scope;
  process.stdout.write(`[ctl] action=runs | scope=${scopeTag} | running=${running.length} | total=${all.length}\n`);
  process.stdout.write(formatRunsSummary(all, { runningOnly: opts.runningOnly, limit: 20 }) + '\n');
}

async function handlePulse(opts, scope) {
  const target = resolveTarget(opts, scope, { allowDetachedSession: false });
  const pulse = enrichRunPulse(target.run);
  process.stdout.write(formatPulseLine(pulse) + '\n');
  const tail = readSafeTraceTail(pulse.traceFile, { engine: pulse.engine, maxLines: 8, maxBytes: 1200 });
  if (tail) {
    process.stdout.write('\n[live-trace-tail]\n' + tail + '\n');
  }
}

async function handleAsk(opts, scope) {
  let question = (opts.question || '').trim();
  if (!question && opts.questionFile) {
    if (!fs.existsSync(opts.questionFile)) {
      process.stdout.write(`[ctl] status=error | code=QUESTION_FILE_NOT_FOUND | path=${opts.questionFile}\n`);
      process.exit(2);
    }
    question = fs.readFileSync(opts.questionFile, 'utf8').trim();
  }
  if (!question) {
    process.stdout.write('[ctl] status=error | code=QUESTION_REQUIRED | detail=Pass -Question "..." or -QuestionFile <path>.\n');
    process.exit(2);
  }

  const target = resolveTarget(opts, scope, { allowDetachedSession: true });
  let pulsePrinted = false;
  const res = await askOne(target, {
    question,
    model: opts.model,
    effort: opts.effort,
    timeoutSec: opts.timeoutSec,
    persistSessionId: true,
    onPulse: (info) => {
      pulsePrinted = true;
      process.stdout.write(`${info.pulseLine}\n`);
    },
  });

  if (!pulsePrinted) process.stdout.write(`${res.pulseLine}\n`);
  if (res.status === 'session_pending' || res.status === 'session_unavailable' || res.status === 'trace_unavailable') {
    process.stdout.write(`[ask] engine=${res.engine} | status=${res.status}\n`);
    if (res.errorDetail) process.stdout.write(`[ask] detail=${res.errorDetail}\n`);
    if (res.traceTail) process.stdout.write(`\n[live-trace-tail]\n${res.traceTail}\n`);
    process.exit(res.exitCode || 0);
  }

  process.stdout.write(`[ask] engine=${res.engine} | model=${res.model} | status=${res.status} | duration=${((res.durationMs || 0) / 1000).toFixed(1)}s\n`);
  if (res.ok) {
    process.stdout.write(`\n${res.answer}\n`);
    process.exit(0);
  }
  if (res.errorDetail) {
    process.stdout.write(`\n[error-tail]\n${res.errorDetail}\n`);
  }
  if (res.traceTail) {
    process.stdout.write(`\n[live-trace-tail]\n${res.traceTail}\n`);
  }
  process.exit(res.exitCode || 1);
}

async function handleCancelGroup(opts, scope) {
  const groupId = opts.group;
  const { group, runs } = collectGroupRuns(groupId, scope);
  if (!group && runs.length === 0) {
    process.stdout.write(`[ctl] status=error | code=GROUP_NOT_FOUND | scope=${scope} | group=${groupId}\n`);
    process.exit(2);
  }

  // 1. Freeze first: batch.mjs re-reads this flag before every fork of a queued task.
  const frozen = updateGroup(groupId, { cancelRequested: true, cancelRequestedAtMs: Date.now() }, scope);
  if (!frozen) {
    process.stdout.write(`[ctl] warning | code=GROUP_RECORD_MISSING | scope=${scope} | group=${groupId} | detail=proceeding with per-run cancellation only\n`);
  }

  let cancelled = 0;
  let alreadyStopped = 0;
  let failed = 0;
  const outcomes = new Map();

  // Pass 1: freeze every queued/reserved member directly (nothing to kill yet).
  for (const run of runs) {
    const latest = readRun(run.runId, scope) || run;
    if (isTerminalStatus(latest.status)) {
      outcomes.set(run.runId, { outcome: 'already_stopped', status: latest.status, terminated: false });
      continue;
    }
    if (latest.status === 'queued' || latest.status === 'reserved') {
      outcomes.set(run.runId, await cancelOne(latest, scope));
    }
  }

  // Pass 2: terminate members that already have a live process.
  for (const run of runs) {
    if (outcomes.has(run.runId)) continue;
    const latest = readRun(run.runId, scope) || run;
    if (isTerminalStatus(latest.status)) {
      outcomes.set(run.runId, { outcome: 'already_stopped', status: latest.status, terminated: false });
      continue;
    }
    outcomes.set(run.runId, await cancelOne(latest, scope));
  }

  const lines = [];
  for (const run of runs) {
    const res = outcomes.get(run.runId) || { outcome: 'already_stopped', terminated: false };
    if (res.outcome === 'terminated' || res.outcome === 'cancelled_before_start') {
      cancelled += 1;
    } else if (res.outcome === 'already_stopped' || res.outcome === 'already_exited') {
      alreadyStopped += 1;
    } else {
      failed += 1;
    }
    const parts = [`- ${run.runId}`, res.outcome, `terminated=${res.terminated === true}`];
    if (res.pid > 0) parts.push(`pid=${res.pid}`);
    if (res.terminationFailed) parts.push('terminationFailed=true');
    if (res.detail) parts.push(`detail=${res.detail.replace(/\r?\n/g, ' ')}`);
    lines.push(parts.join(' | '));
  }

  process.stdout.write(`[ctl] action=cancel | group=${groupId} | total=${runs.length} | cancelled=${cancelled} | alreadyStopped=${alreadyStopped} | failed=${failed}\n`);
  for (const line of lines) process.stdout.write(`${line}\n`);

  // If the coordinator is already gone, finalize the group ourselves so stale "running"
  // group metadata does not pin its members forever.
  const freshGroup = readGroup(groupId, scope);
  if (freshGroup && isActiveStatus(freshGroup.status)) {
    const batchPid = Number(freshGroup.batchPid) || 0;
    const batchAlive = batchPid > 0 && isPidAliveFast(batchPid);
    const members = runs.map((r) => readRun(r.runId, scope) || r).filter(Boolean);
    const allTerminal = members.length > 0 && members.every((r) => isTerminalStatus(r.status));
    if (!batchAlive && allTerminal) {
      const okCount = members.filter((r) => r.status === 'ok').length;
      const cancelledCount = members.filter((r) => r.status === 'cancelled').length;
      const failedCount = members.length - okCount - cancelledCount;
      updateGroup(groupId, {
        status: failedCount > 0 ? 'error' : (cancelledCount > 0 ? 'cancelled' : 'ok'),
        endedAtMs: Date.now(),
        durationMs: Math.max(0, Date.now() - (freshGroup.createdAtMs || Date.now())),
        total: members.length,
        ok: okCount,
        failed: failedCount,
        cancelled: cancelledCount,
        counts: { total: members.length, ok: okCount, failed: failedCount, cancelled: cancelledCount },
      }, scope);
    }
  }

  process.exit(failed > 0 ? 1 : 0);
}

async function handleCancel(opts, scope) {
  if (opts.group) {
    if (opts.runId || opts.sessionId || opts.allScopes) {
      process.stdout.write('[ctl] status=error | code=INVALID_ARGS | detail=-Action cancel -Group cannot be combined with -RunId, -SessionId, or -All.\n');
      process.exit(2);
    }
    await handleCancelGroup(opts, scope);
    return;
  }

  const target = resolveTarget(opts, scope, { allowDetachedSession: false });
  const run = target.run;
  const res = await cancelOne(run, target.scope);

  const parts = ['action=cancel', `run=${run.runId}`];
  if (run.label) parts.push(`label="${run.label}"`);
  if (res.pid > 0) parts.push(`pid=${res.pid}`);
  parts.push(`status=${res.outcome}`);
  if (res.terminated) parts.push('terminated=true');
  if (res.terminationFailed) parts.push('terminationFailed=true');
  if (res.detail) parts.push(`detail=${res.detail.replace(/\r?\n/g, ' ')}`);
  process.stdout.write(`[ctl] ${parts.join(' | ')}\n`);

  const okOutcomes = new Set(['already_stopped', 'already_exited', 'pid_reused_refused', 'terminated', 'cancelled_before_start']);
  process.exit(okOutcomes.has(res.outcome) ? 0 : 1);
}

function terminalPrinter(doneCount) {
  let snippetChars = 2400, snippetLines = 32;
  let remainingDone = doneCount;
  return (record, pulse) => {
    const verdict = record.verdict ? ` | verdict=${record.verdict}` : '';
    process.stdout.write(`- ${pulse.runId} | ${pulse.effectiveStatus}${verdict} | duration=${formatDuration(pulse.elapsedSec)} | out=${record.outFile || '(none)'}\n`);
    if (snippetLines > 0 && snippetChars > 0) {
      const maxChars = Math.min(300, Math.floor(snippetChars / remainingDone));
      const maxLines = Math.min(4, Math.max(1, Math.floor(snippetLines / remainingDone)));
      const snippet = record.status !== 'ok' && record.errorTail
        ? safeSuffix(record.errorTail, maxChars, maxLines).trimStart()
        : renderInlineSnapshot(record, { maxChars, maxLines }).text;
      if (snippet) {
        process.stdout.write(snippet + '\n');
        snippetChars -= snippet.length + 1;
        snippetLines -= snippet.split('\n').length;
      }
    }
    remainingDone--;
  };
}

async function handleCheck(opts, scope) {
  let question = (opts.question || '').trim();
  if (!question && opts.questionFile) {
    if (!fs.existsSync(opts.questionFile)) {
      process.stdout.write(`[ctl] status=error | code=QUESTION_FILE_NOT_FOUND | path=${opts.questionFile}\n`);
      process.exit(2);
    }
    question = fs.readFileSync(opts.questionFile, 'utf8').trim();
  }
  if (!question) question = DEFAULT_CHECK_QUESTION;

  let runs = [];
  let groupId = '';
  let runId = '';
  if (opts.group) {
    groupId = opts.group;
    const collected = collectGroupRuns(groupId, scope);
    if (!collected.group && collected.runs.length === 0) {
      process.stdout.write(`[ctl] status=error | code=GROUP_NOT_FOUND | scope=${scope} | group=${groupId}\n`);
      process.exit(2);
    }
    runs = collected.runs;
  } else {
    try {
      runId = sanitizeRunId(opts.runId);
    } catch (err) {
      process.stdout.write(`[ctl] status=error | code=INVALID_RUN_ID | detail=${err.message}\n`);
      process.exit(2);
    }
    const rec = readRun(runId, scope);
    if (!rec) {
      process.stdout.write(`[ctl] status=error | code=RUN_NOT_FOUND | scope=${scope} | runId=${runId}\n`);
      printAvailableRunsHint(scope);
      process.exit(2);
    }
    runs = [rec];
  }

  const classify = (pulse) => {
    if (!pulse.alive && isTerminalStatus(pulse.effectiveStatus)) return 'done';
    return ['reserved', 'queued'].includes(pulse.status) ? 'pending' : 'active';
  };

  // Finished members need only registry data. Avoid even stat'ing a reused trace path.
  const checkPulse = run => isTerminalStatus(run.status)
    ? enrichRunPulse({ ...run, traceFile: '' }) : enrichRunPulse(run);
  const initialPulses = runs.map(checkPulse).filter(Boolean);
  const active = initialPulses.filter((p) => p.alive && p.status === 'running');

  const askResults = new Map();
  // Absolute millisecond deadline: it bounds STARTING asks and forces in-flight temporary
  // ask children to be aborted, so `check` settles within a short grace window.
  const checkStartedAtMs = Date.now();
  const deadlineMs = checkStartedAtMs + Math.max(1, opts.timeoutSec || 120) * 1000;
  const abortController = new AbortController();
  let hardAbortTimer = null;

  if (!opts.noAsk && active.length > 0) {
    hardAbortTimer = setTimeout(() => {
      try { abortController.abort(); } catch {}
    }, Math.max(0, deadlineMs - Date.now()));
    hardAbortTimer.unref?.();

    const concurrency = Math.max(1, Math.min(opts.checkConcurrency || 4, active.length));
    let cursor = 0;
    const worker = async () => {
      for (;;) {
        const index = cursor++;
        if (index >= active.length) return;
        const snapshot = active[index];
        const remainingMs = deadlineMs - Date.now();
        if (remainingMs < 1000 || abortController.signal.aborted) {
          askResults.set(snapshot.runId, { skipped: true, reason: 'deadline' });
          continue;
        }
        // Re-check right before asking: a task may have finished while it sat in the queue.
        const fresh = readRun(snapshot.runId, scope) || snapshot;
        if (!isActiveStatus(fresh.status)) {
          askResults.set(snapshot.runId, { skipped: true, reason: 'finished' });
          continue;
        }
        const freshPulse = enrichRunPulse(fresh);
        if (!freshPulse?.alive || freshPulse.status !== 'running') {
          askResults.set(snapshot.runId, { skipped: true, reason: 'not_running' });
          continue;
        }
        const askTimeoutSec = Math.max(1, Math.floor(Math.min(opts.askTimeoutSec || 45, remainingMs / 1000)));
        const res = await askOne(
          {
            run: fresh,
            engine: fresh.engine,
            sessionId: fresh.sessionId || '',
            cwd: fresh.cwd || process.cwd(),
            scope,
          },
          {
            question,
            model: opts.model,
            effort: opts.effort,
            timeoutSec: askTimeoutSec,
            persistSessionId: false,
            signal: abortController.signal,
          }
        );
        askResults.set(snapshot.runId, res);
      }
    };
    const allAsks = Promise.all(Array.from({ length: concurrency }, () => worker())).catch(() => {});
    // Bounded grace window: never wait 10+ seconds past the deadline for a hung ask child.
    let settleTimer = null;
    const settleDeadline = new Promise((resolve) => {
      settleTimer = setTimeout(resolve, Math.max(0, deadlineMs + 1500 - Date.now()));
      settleTimer.unref?.();
    });
    await Promise.race([allAsks, settleDeadline]);
    if (settleTimer) clearTimeout(settleTimer);
    try { abortController.abort(); } catch {}
    if (hardAbortTimer) clearTimeout(hardAbortTimer);
  }

  // Fresh registry snapshots AFTER asks: a run that finished during check must be
  // displayed as completed (and its stale ask answer discarded).
  const finalRecords = runs.map((r) => readRun(r.runId, scope) || r);
  const finalPulses = finalRecords.map(checkPulse).filter(Boolean);
  const classes = finalPulses.map(classify);
  const doneCount = classes.filter((c) => c === 'done').length;
  const runningCount = classes.filter((c) => c === 'active').length;
  const queuedCount = classes.filter((c) => c === 'pending').length;

  const label = groupId ? `group=${groupId}` : `run=${runId}`;
  process.stdout.write(`[ctl] action=check | ${label} | total=${runs.length} | done=${doneCount} | running=${runningCount} | queued=${queuedCount}\n`);

  const buckets = runningCount ? remainingBuckets() : null;
  const now = Date.now();
  const printTerminal = terminalPrinter(doneCount);
  for (let i = 0; i < finalRecords.length; i++) {
    const pulse = finalPulses[i];
    const cls = classes[i];
    if (cls === 'done') {
      printTerminal(finalRecords[i], pulse);
      continue;
    }
    if (pulse.status !== 'running') {
      process.stdout.write(formatPulseLine(pulse) + '\n');
      continue;
    }

    const ask = askResults.get(pulse.runId);
    const askPulseLine = ask && ask.pulseLine ? ask.pulseLine : formatPulseLine(pulse);
    const hint = formatRemaining(finalRecords[i], buckets, now, true);
    process.stdout.write(`${askPulseLine} | ${hint}\n`);
    if (!opts.noAsk && ask && ask.ok && ask.answer) {
      // Hard cap (matches README): never exceed 500 chars including the ellipsis.
      const answer = ask.answer.length > 500 ? `${ask.answer.slice(0, 497)}...` : ask.answer;
      process.stdout.write(answer + '\n');
      continue;
    }
    const tail = pulse.traceFile
      ? readSafeTraceTail(pulse.traceFile, { engine: pulse.engine, maxLines: 8, maxBytes: 1200 })
      : '';
    process.stdout.write(`[live-trace-tail]\n${tail || '(unavailable)'}\n`);
  }

  if (runningCount > 0 || queuedCount > 0) {
    process.stdout.write(`${CHECK_BATCH_NOTE_RUNNING}\n`);
  } else {
    process.stdout.write(`${CHECK_BATCH_NOTE_DONE}\n`);
  }
  // Safety net: aborting a hung temp ask child must never let its handles keep `check`
  // alive past the bounded grace window.
  const bail = setTimeout(() => process.exit(0), 2000);
  bail.unref?.();
  return 0;
}

async function handleQuota(opts) {
  if (opts.runId || opts.scope || opts.allScopes) {
    process.stdout.write('[ctl] status=error | code=INVALID_ARGS | detail=-Action quota does not accept -RunId, -Scope, or -All. Use optional -Engine and -SessionId.\n');
    process.exit(2);
  }

  const enginesDir = path.join(path.dirname(fileURLToPath(import.meta.url)), 'engines');
  let engineNames = [];
  if (opts.engine) {
    try {
      engineNames = [sanitizeEngineName(opts.engine)];
    } catch (err) {
      process.stdout.write(`[ctl] status=error | code=INVALID_ENGINE | detail=${err.message}\n`);
      process.exit(2);
    }
  } else if (fs.existsSync(enginesDir)) {
    engineNames = fs.readdirSync(enginesDir)
      .filter((f) => f.endsWith('.mjs'))
      .map((f) => f.slice(0, -4))
      .sort();
  }

  let printed = 0;
  for (const engineName of engineNames) {
    let mod;
    try {
      mod = await loadEngine(engineName);
    } catch (err) {
      if (opts.engine) {
        process.stdout.write(`[ctl] status=error | code=UNKNOWN_ENGINE | detail=${err.message}\n`);
        process.exit(2);
      }
      continue;
    }
    if (typeof mod.getQuota !== 'function') {
      if (opts.engine) {
        process.stdout.write(`[ctl] action=quota | engine=${engineName} | status=unsupported | detail=Engine does not expose local quota snapshots.\n`);
        process.exit(2);
      }
      continue;
    }

    let q = null;
    try {
      q = await mod.getQuota({ sessionId: opts.sessionId || '', verbose: true });
    } catch {
      q = null;
    }
    printed += 1;
    if (!q || !q.summary) {
      process.stdout.write(`[ctl] action=quota | engine=${engineName} | status=unavailable | detail=Quota information unavailable (no local snapshot or live query failed).\n`);
      continue;
    }
    const parts = [
      'action=quota',
      `engine=${engineName}`,
      ...(q.plan ? [`plan=${q.plan}`] : []),
      ...(q.limitId && q.limitId !== engineName ? [`limit=${q.limitId}`] : []),
      `quota=${q.summary}`,
      ...(Number.isFinite(q.ageSec) ? [`updated=${formatDuration(q.ageSec)} ago`] : []),
      ...(q.sessionId ? [`session=${q.sessionId}`] : []),
    ];
    process.stdout.write(`[ctl] ${parts.join(' | ')}\n`);
  }

  if (printed === 0) {
    process.stdout.write('[ctl] action=quota | status=unavailable | detail=No engine supports local quota snapshots.\n');
  }
}

function invalidArgs(detail) {
  console.log(`[ctl] status=error | code=INVALID_ARGS | detail=${detail}`);
  process.exitCode = 2;
  return 2;
}

function handleStats(opts, scope) {
  if (opts.allScopes && opts.scope) return invalidArgs('-All and -Scope are mutually exclusive.');
  if (opts.mode && !['read', 'write'].includes(opts.mode)) return invalidArgs('Expected read or write.');
  const buckets = durationStats(listRuns({ scope, allScopes: opts.allScopes }), opts);
  const samples = buckets.reduce((sum, b) => sum + b.n, 0);
  console.log(`[ctl] action=stats | scope=${opts.allScopes ? 'all' : scope} | samples=${samples} | buckets=${buckets.length}`);
  const duration = ms => formatDuration(ms < 1000 ? ms / 1000 : Math.round(ms / 1000));
  for (const b of buckets) {
    const p80 = b.n >= 3 ? ` | p80=${duration(b.p80)}` : '';
    const confidence = b.confidence === 'normal' ? '' : ` | confidence=${b.confidence}`;
    console.log(`- ${b.engine} | ${b.model} | ${b.effort || '-'} | ${b.mode} | n=${b.n} | p50=${duration(b.p50)}${p80} | retried=${b.retried}${confidence}`);
  }
}

const executionFailures = new Set(['error', 'timeout', 'stalled', 'empty', 'incomplete_turn', 'exited_unexpectedly']);

function remainingBuckets() {
  try {
    const stats = durationStats(listRuns({ allScopes: true }));
    return new Map(stats.map(b => [bucketKey(b), b]));
  } catch {
    // Optional history must never turn a successful wait into a read error.
    return new Map();
  }
}

const seconds = ms => `${+(ms / 1000).toFixed(1)}s`;

function formatRemaining(run, buckets, now, compact = false) {
  const e = estimateRemaining(run, buckets, now);
  if (e.kind === 'unknown') return `estRem=unknown(n=${e.n})`;
  const prefix = compact ? '' : `bucket=p50:${seconds(e.p50Ms)}/p80:${seconds(e.p80Ms)} | `;
  if (e.kind === 'normal') return prefix + `estRem=${seconds(e.remP50Ms)}..${seconds(e.remP80Ms)}`;
  if (e.kind === 'tail') return prefix + `estRem<=${seconds(e.remP80Ms)}(to p80)`;
  return prefix + `overP80(+${seconds(e.overMs)})`;
}

function waitSnapshot(records, afterDone, now) {
  const terminal = [];
  let running = 0, queued = 0, retrying = 0, stale = 0;
  for (const r of records) {
    if (!r.status) throw new Error(`Missing status for ${r.runId}`);
    if (isTerminalStatus(r.status)) {
      if (!Number.isFinite(r.endedAtMs)) throw new Error(`Missing endedAtMs for ${r.runId}`);
      terminal.push(r);
    } else if (['reserved', 'queued'].includes(r.status)) {
      queued++;
    } else {
      running++;
      if (r.networkRetries > 0 || r.retrying) retrying++;
      if (r.stale || enrichRunPulse(r).stale) stale++;
    }
  }
  terminal.sort((a, b) => a.endedAtMs - b.endedAtMs || (a.runId < b.runId ? -1 : a.runId > b.runId ? 1 : 0));
  const unseen = terminal.slice(afterDone);
  // Sorted future completions start contributing only at their own timestamps.
  let rate = 0, areaSec = 0;
  for (const r of unseen) {
    if (r.endedAtMs > now) break;
    rate++;
    areaSec += (now - r.endedAtMs) / 1000;
  }
  return { running, queued, retrying, stale, done: terminal.length, unseen, areaSec, rate };
}

function printWait(opts, snapshot, reason, records, now) {
  const { running, queued, retrying, stale, done, unseen, areaSec } = snapshot;
  console.log(`[ctl] action=wait | group=${opts.group} | reason=${reason} | total=${done + running + queued} | done=${done} | new=${unseen.length} | running=${running} | queued=${queued} | area=${+areaSec.toFixed(3)}s | alpha=${opts.alphaSec}s | nextAfterDone=${done}`);
  console.log(`[health] stale=${stale} | retrying=${retrying} | queued=${queued}`);
  const printTerminal = terminalPrinter(unseen.length);
  for (const r of unseen) printTerminal(r, {
    runId: r.runId, effectiveStatus: r.status,
    elapsedSec: Math.round((r.durationMs ?? (r.endedAtMs - r.startedAtMs)) / 1000),
  });
  if (running) {
    const buckets = remainingBuckets();
    console.log('[remaining]');
    for (const r of records) {
      if (isTerminalStatus(r.status) || ['reserved', 'queued'].includes(r.status)) continue;
      const elapsed = Number.isFinite(r.startedAtMs) ? seconds(Math.max(0, now - r.startedAtMs)) : 'unknown';
      console.log(`runId=${r.runId} | elapsed=${elapsed} | ${formatRemaining(r, buckets, now)}`);
    }
  }
  if (queued) console.log(`[queued] count=${queued}`);
  if (running || queued) console.log('[batch-note] Original batch still has unsettled tasks.');
}

// A crashed coordinator may leave no filesystem event. Wait on its Windows process
// handle and the waiter's own handle so the helper also exits if the waiter is killed.
function observeCoordinator(group, onExit, onError) {
  const script = `
    $ErrorActionPreference = 'Stop'
    $owner = Get-Process -Id ${process.pid} -ErrorAction SilentlyContinue
    $batch = Get-Process -Id ${group.batchPid} -ErrorAction SilentlyContinue
    if (!$owner -or !$batch) { exit 0 }
    if ($env:EXPECTED_BATCH_START) {
      $expected = ([datetime]$env:EXPECTED_BATCH_START).ToUniversalTime().Ticks
      $delta = $batch.StartTime.ToUniversalTime().Ticks - $expected
      if ($delta -le -10 -or $delta -ge 10) { exit 0 }
    }
    Wait-Process -InputObject $owner,$batch -Any
  `;
  const child = spawn('pwsh', ['-NoProfile', '-NonInteractive', '-Command', script], {
    windowsHide: true, stdio: 'ignore',
    env: { ...process.env, EXPECTED_BATCH_START: group.batchCreationTime || '' },
  });
  child.on('error', onError);
  child.on('exit', code => code === 0 ? onExit() : onError(new Error('Coordinator watcher failed')));
  return child;
}

function handleWait(opts, scope) {
  if (!opts.group || opts.runId || opts.sessionId || opts.allScopes ||
      !Number.isSafeInteger(opts.afterDone) || opts.afterDone < 0 ||
      !Number.isFinite(opts.alphaSec) || opts.alphaSec < 0 ||
      !Number.isSafeInteger(opts.timeoutSec) || opts.timeoutSec <= 0) {
    return invalidArgs('Expected -Group, nonnegative AfterDone and AlphaSec, and positive integer TimeoutSec.');
  }
  if (opts.any) opts.alphaSec = 0;
  const start = Date.now();
  const deadline = start + opts.timeoutSec * 1000;
  const grace = Math.min(deadline, start + 5000);
  const groupPath = groupFilePath(opts.group, scope);
  const groupsDir = path.dirname(groupPath);
  const scopePath = path.dirname(groupsDir);

  return new Promise(resolve => {
    const watchers = new Map();
    let timer, debounce, fixed, observer, coordinatorExited = false, finished = false;
    function finish(code, error, detail) {
      if (finished) return;
      finished = true;
      clearTimeout(timer);
      clearTimeout(debounce);
      for (const watcher of watchers.values()) watcher.close();
      observer?.kill();
      if (error) console.log(`[ctl] status=error | code=${error} | group=${opts.group} | detail=${detail}`);
      resolve(code);
    }
    const fail = err => finish(1, 'WAIT_READ_ERROR', err.message);
    function changed() {
      if (finished || debounce) return;
      debounce = setTimeout(() => { debounce = null; scan(); }, 50);
    }
    // During reservation even the scope may be absent. Subscribe to the nearest
    // existing ancestor first, then descend again before reading the group.
    function subscribe(dir) {
      if (watchers.has(dir)) return true;
      try {
        watchers.set(dir, fs.watch(dir, changed).on('error', fail));
        return true;
      } catch (err) {
        if (err.code !== 'ENOENT' || fixed) throw err;
        return false;
      }
    }
    function subscribeScope(dir) {
      if (subscribe(dir)) return true;
      const parent = path.dirname(dir);
      return parent !== dir && subscribeScope(parent) && subscribe(dir);
    }
    function ready() {
      if (!subscribeScope(scopePath)) return false;
      if (!subscribe(groupsDir)) return false;
      for (const [dir, watcher] of watchers) {
        if (dir !== scopePath && dir !== groupsDir) {
          watcher.close();
          watchers.delete(dir);
        }
      }
      return true;
    }
    function schedule(time) {
      timer = setTimeout(scan, Math.min(2147483647, Math.max(0, time - Date.now())));
    }
    function scan() {
      if (finished) return;
      clearTimeout(timer);
      try {
        let group;
        if (ready()) {
          try { group = JSON.parse(fs.readFileSync(groupPath, 'utf8')); }
          catch (err) { if (fixed || err.code !== 'ENOENT') throw err; }
        }
        if (group === undefined) {
          if (Date.now() >= grace) return finish(2, 'GROUP_NOT_FOUND', scope);
          return schedule(grace);
        }
        const { batchInstanceId, runIds, batchPid, status } = group;
        if (!batchInstanceId || !Array.isArray(runIds) || !runIds.length || new Set(runIds).size !== runIds.length ||
            runIds.some(id => typeof id !== 'string' || !id || sanitizeRunId(id) !== id)) {
          throw new Error('Invalid group metadata');
        }
        fixed ??= group;
        if ((group.groupId && group.groupId !== opts.group) || fixed.batchInstanceId !== batchInstanceId ||
            fixed.runIds.length !== runIds.length || fixed.runIds.some((id, i) => id !== runIds[i])) {
          return finish(2, 'INSTANCE_MISMATCH', 'Group identity or membership changed');
        }
        const records = runIds.map(id => JSON.parse(fs.readFileSync(runFilePath(id, scope), 'utf8')));
        if (records.some((r, i) => r.runId !== runIds[i] || r.batchInstanceId !== batchInstanceId)) {
          return finish(2, 'INSTANCE_MISMATCH', 'Member identity changed');
        }
        const now = Date.now();
        const snapshot = waitSnapshot(records, opts.afterDone, now);
        const { running, queued, unseen, areaSec } = snapshot;
        const active = running + queued > 0;
        const hasPid = Number.isInteger(batchPid) && batchPid > 0;
        const crashed = ['crashed', 'exited_unexpectedly'].includes(status) ||
          (active && (coordinatorExited || (hasPid && !isPidAliveFast(batchPid)) || ['error', 'ok', 'cancelled'].includes(status)));
        let reason;
        if (crashed || records.some(r => r.terminationFailed && isActiveStatus(r.status)) ||
            unseen.some(r => r.terminationFailed || executionFailures.has(r.status))) reason = 'health';
        else if (!active) reason = 'all_done';
        else if (unseen.length && !opts.alphaSec) reason = 'any';
        else if (unseen.length && areaSec >= opts.alphaSec) reason = 'area';
        else if (now >= deadline) reason = 'timeout';
        if (reason) {
          printWait(opts, snapshot, reason, records, now);
          return finish(0);
        }
        if (!observer && hasPid && process.platform === 'win32') {
          observer = observeCoordinator(group, () => { coordinatorExited = true; scan(); }, fail);
        }
        const { rate } = snapshot;
        const delay = rate ? Math.ceil((opts.alphaSec - areaSec) * 1000 / rate) : Infinity;
        schedule(Math.min(deadline, now + delay, unseen[rate]?.endedAtMs ?? Infinity));
      } catch (err) { fail(err); }
    }
    scan();
  });
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.action === 'quota') {
    await handleQuota(opts);
    return;
  }

  if (opts.group) {
    try {
      opts.group = sanitizeGroupId(opts.group);
    } catch (err) {
      process.stdout.write(`[ctl] status=error | code=INVALID_GROUP | detail=${err.message}\n`);
      process.exit(2);
    }
    if (!['runs', 'cancel', 'check', 'wait'].includes(opts.action)) {
      process.stdout.write(`[ctl] status=error | code=INVALID_ARGS | detail=-Group is only supported by runs, cancel, check, and wait (action=${opts.action || '(none)'}).\n`);
      process.exit(2);
    }
  }
  if (opts.action === 'cancel' && opts.group && (opts.runId || opts.sessionId || opts.allScopes)) {
    process.stdout.write('[ctl] status=error | code=INVALID_ARGS | detail=-Action cancel -Group cannot be combined with -RunId, -SessionId, or -All.\n');
    process.exit(2);
  }
  if (opts.action === 'check' && opts.group && opts.runId) {
    process.stdout.write('[ctl] status=error | code=INVALID_ARGS | detail=-Action check accepts either -Group or -RunId, not both.\n');
    process.exit(2);
  }
  if (opts.action === 'check' && !opts.group && !opts.runId) {
    process.stdout.write('[ctl] status=error | code=TARGET_REQUIRED | detail=-Action check requires -Group <groupId> or -RunId <runId>.\n');
    process.exit(2);
  }

  let scope;
  try {
    scope = resolveScope(opts.scope);
  } catch (err) {
    process.stdout.write(`[ctl] status=error | code=INVALID_SCOPE | detail=${err.message}\n`);
    process.exit(2);
  }
  if (opts.action === 'stats') return handleStats(opts, scope);
  if (opts.action === 'wait') {
    process.exitCode = await handleWait(opts, scope);
    return;
  }
  if (opts.scope && !opts.allScopes) {
    const existingScopes = listScopes();
    if (!existingScopes.includes(scope)) {
      process.stdout.write(`[ctl] status=error | code=SCOPE_NOT_FOUND | scope=${scope} | available=${existingScopes.join(',') || '(none)'}\n`);
      process.exit(2);
    }
  }
  switch (opts.action) {
    case 'runs': await handleRuns(opts, scope); break;
    case 'pulse': await handlePulse(opts, scope); break;
    case 'ask': await handleAsk(opts, scope); break;
    case 'cancel': await handleCancel(opts, scope); break;
    case 'check': await handleCheck(opts, scope); break;
    default:
      process.stdout.write('[ctl] status=error | code=INVALID_ACTION | detail=Use -Action runs|pulse|ask|cancel|quota|check|stats|wait\n');
      process.exit(2);
  }
}

main().catch((err) => {
  console.error(`[ctl] fatal: ${err?.stack || err}`);
  process.exit(1);
});
