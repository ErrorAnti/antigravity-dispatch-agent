// dispatch-lib/runs.mjs — Lightweight run registry, process liveness, and safe UTF-8 trace tail helpers.
import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { spawnSync } from 'node:child_process';

const LIB_DIR = path.dirname(fileURLToPath(import.meta.url));
export const RUNS_DIR = path.join(LIB_DIR, 'runs');
export const STALE_THRESHOLD_SEC = 600;
export const MAX_FINISHED_RUNS = 200;

// -------------------------------------------------------------------- lifecycle

// Non-terminal states in the run lifecycle. Everything else is terminal.
export const NON_TERMINAL_STATUSES = new Set([
  'reserved',
  'queued',
  'starting',
  'running',
  'cancel_requested',
  'finishing',
]);

export function isTerminalStatus(status) {
  return Boolean(status) && !NON_TERMINAL_STATUSES.has(status);
}

export function isActiveStatus(status) {
  return NON_TERMINAL_STATUSES.has(status);
}

export function sanitizeScope(raw) {
  const s = String(raw || '').trim();
  if (!s) return '';
  if (/^[._]/.test(s)) {
    throw new Error(`Invalid Scope "${s}": leading "." or "_" is reserved for internal registry entries (e.g. "_groups", ".registry.lockdir").`);
  }
  if (s === '.' || s === '..' || !/^[a-zA-Z0-9._-]{1,80}$/.test(s)) {
    throw new Error(`Invalid Scope "${s}": only [a-zA-Z0-9._-] (excluding "." / "..") up to 80 chars allowed.`);
  }
  return s;
}

export function resolveScope(explicitScope = '') {
  if (explicitScope) return sanitizeScope(explicitScope);
  const envScope =
    process.env.DISPATCH_SCOPE ||
    process.env.ANTIGRAVITY_CONVERSATION_ID ||
    process.env.CODEX_THREAD_ID ||
    process.env.OPENCODE_SESSION_ID ||
    process.env.CLAUDE_SESSION_ID ||
    '';
  if (envScope) {
    try { return sanitizeScope(envScope); } catch {}
  }
  return 'default';
}

export function scopeDir(scope = '') {
  const s = resolveScope(scope);
  return path.join(RUNS_DIR, s);
}

export function ensureRunsDir(scope = '') {
  fs.mkdirSync(scopeDir(scope), { recursive: true });
}

export function sanitizeEngineName(raw) {
  const s = String(raw || '').trim().toLowerCase();
  if (!/^[a-z0-9_-]{1,32}$/.test(s)) {
    throw new Error(`Invalid engine name "${raw}": only [a-z0-9_-] allowed.`);
  }
  return s;
}

const WIN_RESERVED_NAME_RE = /^(con|prn|aux|nul|com[1-9]|lpt[1-9])(\.|$)/i;

export function sanitizeRunId(raw) {
  const s = String(raw || '').trim();
  if (!s) return '';
  if (/^[._]/.test(s)) {
    throw new Error(`Invalid RunId "${s}": leading "." or "_" is reserved for internal registry files (e.g. "_groups", ".registry.lockdir").`);
  }
  if (s === '.' || s === '..' || !/^[a-zA-Z0-9._-]{1,64}$/.test(s)) {
    throw new Error(`Invalid RunId "${s}": only [a-zA-Z0-9._-] (excluding "." / "..") up to 64 chars allowed.`);
  }
  if (/\.prev-\d+$/i.test(s)) {
    throw new Error(`Invalid RunId "${s}": suffix ".prev-<digits>" is reserved for legacy archives.`);
  }
  if (WIN_RESERVED_NAME_RE.test(s)) {
    throw new Error(`Invalid RunId "${s}": Windows reserved device names are not allowed.`);
  }
  return s;
}

export function sanitizeGroupId(raw) {
  const s = String(raw || '').trim();
  if (!s) return '';
  if (/^[._]/.test(s)) {
    throw new Error(`Invalid GroupId "${s}": leading "." or "_" is reserved for internal registry files (e.g. "_groups", ".registry.lockdir").`);
  }
  if (s === '.' || s === '..' || !/^[a-zA-Z0-9._-]{1,64}$/.test(s)) {
    throw new Error(`Invalid GroupId "${s}": only [a-zA-Z0-9._-] (excluding "." / "..") up to 64 chars allowed.`);
  }
  if (/\.prev-\d+$/i.test(s)) {
    throw new Error(`Invalid GroupId "${s}": suffix ".prev-<digits>" is reserved for legacy archives.`);
  }
  if (WIN_RESERVED_NAME_RE.test(s)) {
    throw new Error(`Invalid GroupId "${s}": Windows reserved device names are not allowed.`);
  }
  return s;
}

export function generateRunId(engine, hint = '') {
  const rand = crypto.randomBytes(3).toString('hex');
  const cleanedHint = String(hint || '')
    .replace(/[^a-zA-Z0-9._-]+/g, '-')
    .replace(/-{2,}/g, '-')
    .replace(/^[-.]+|[-.]+$/g, '')
    .slice(0, 57)
    .replace(/[-.]+$/, '');
  if (cleanedHint && cleanedHint !== '.' && cleanedHint !== '..' && !WIN_RESERVED_NAME_RE.test(cleanedHint)) {
    const candidate = `${cleanedHint}-${rand}`;
    if (!/\.prev-\d+$/i.test(candidate)) return candidate;
  }
  const prefix = engine === 'opencode' ? 'oc' : (engine === 'codex' ? 'cx' : String(engine || 'run').slice(0, 4));
  const now = new Date();
  const hhmm = `${String(now.getHours()).padStart(2, '0')}${String(now.getMinutes()).padStart(2, '0')}`;
  return `${prefix}-${hhmm}-${rand}`;
}

export function runFilePath(runId, scope = '') {
  if (scope === 'legacy') return path.join(RUNS_DIR, `${sanitizeRunId(runId)}.json`);
  return path.join(scopeDir(scope), `${sanitizeRunId(runId)}.json`);
}

// -------------------------------------------------------------------- group metadata

function groupsDirPath(scope = '') {
  if (scope === 'legacy') return path.join(RUNS_DIR, '_groups');
  return path.join(scopeDir(scope), '_groups');
}

export function groupFilePath(groupId, scope = '') {
  const id = sanitizeGroupId(groupId);
  if (!id) throw new Error('GroupId is required.');
  return path.join(groupsDirPath(scope), `${id}.json`);
}

export function readGroup(groupId, scope = '') {
  try {
    const p = groupFilePath(groupId, scope);
    if (!fs.existsSync(p)) return null;
    const data = JSON.parse(fs.readFileSync(p, 'utf8'));
    if (!data || typeof data !== 'object') return null;
    if (!data.groupId) data.groupId = sanitizeGroupId(groupId);
    return data;
  } catch {
    return null;
  }
}

export function writeGroup(groupRecord, scope = '') {
  if (!groupRecord || typeof groupRecord !== 'object') throw new Error('writeGroup requires a group record.');
  const id = sanitizeGroupId(groupRecord.groupId);
  if (!id) throw new Error('writeGroup requires groupRecord.groupId.');
  const resolvedScope = scope === 'legacy' ? 'legacy' : resolveScope(scope || groupRecord.scope || '');
  const p = groupFilePath(id, resolvedScope);
  const next = {
    ...groupRecord,
    groupId: id,
    scope: resolvedScope,
    updatedAtMs: Date.now(),
  };
  if (!Number.isFinite(next.createdAtMs)) next.createdAtMs = next.updatedAtMs;
  return withRegistryLock(() => {
    writeJsonAtomic(p, next);
    return p;
  });
}

export function updateGroup(groupId, patch, scope = '', { validate } = {}) {
  const id = sanitizeGroupId(groupId);
  if (!id) return null;
  const resolvedScope = scope === 'legacy' ? 'legacy' : resolveScope(scope);
  return withRegistryLock(() => {
    const cur = readGroup(id, resolvedScope);
    if (!cur) return null;
    // Validate member snapshots under the same registry lock as the group write.
    if (validate) validate(cur);
    const next = {
      ...cur,
      ...(patch && typeof patch === 'object' ? patch : {}),
      groupId: id,
      scope: cur.scope || resolvedScope,
      createdAtMs: Number.isFinite(cur.createdAtMs) ? cur.createdAtMs : Date.now(),
      updatedAtMs: Date.now(),
    };
    writeJsonAtomic(groupFilePath(id, resolvedScope), next);
    return next;
  });
}

export function listGroups({ scope = '', allScopes = false } = {}) {
  const out = [];
  const readGroupsFromDir = (dirPath, scopeName) => {
    if (!fs.existsSync(dirPath)) return;
    let dirents;
    try { dirents = fs.readdirSync(dirPath, { withFileTypes: true }); } catch { return; }
    for (const d of dirents) {
      if (!d.isFile() || !d.name.endsWith('.json') || d.name.startsWith('.')) continue;
      try {
        const data = JSON.parse(fs.readFileSync(path.join(dirPath, d.name), 'utf8'));
        if (!data || typeof data !== 'object') continue;
        if (!data.groupId) data.groupId = d.name.slice(0, -5);
        if (!data.scope) data.scope = scopeName;
        out.push(data);
      } catch {}
    }
  };

  if (allScopes) {
    // Read the `_groups` directory directly: legacy scope names (e.g. `_foo`, `.foo`) no
    // longer pass sanitizeScope, so they must never be routed through groupsDirPath().
    for (const s of listScopes()) readGroupsFromDir(path.join(RUNS_DIR, s, '_groups'), s);
    readGroupsFromDir(path.join(RUNS_DIR, '_groups'), 'legacy');
  } else {
    const s = resolveScope(scope);
    readGroupsFromDir(groupsDirPath(s), s);
  }
  out.sort((a, b) => (b.startedAtMs || b.createdAtMs || b.updatedAtMs || 0) - (a.startedAtMs || a.createdAtMs || a.updatedAtMs || 0));
  return out;
}

// -------------------------------------------------------------------- process liveness

export function isPidAliveFast(pid) {
  if (!Number.isFinite(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return err?.code === 'EPERM';
  }
}

export function getProcessCreationTime(pid) {
  if (!Number.isFinite(pid) || pid <= 0) return '';
  if (process.platform !== 'win32') return '';
  const res = spawnSync(
    'pwsh',
    ['-NoProfile', '-Command', `$p = Get-CimInstance Win32_Process -Filter "ProcessId=${pid}" -ErrorAction SilentlyContinue; if ($p) { $p.CreationDate.ToUniversalTime().ToString('o') }`],
    { encoding: 'utf8', windowsHide: true, timeout: 5000 }
  );
  return (res.stdout || '').trim();
}

// Capture both timestamps in the worker's existing harness lookup, after claim.
export function getWorkerCreationTimes(childPid) {
  if (!Number.isInteger(childPid) || childPid <= 0 || process.platform !== 'win32') return {};
  const res = spawnSync('pwsh', ['-NoProfile', '-Command',
    `Get-CimInstance Win32_Process -Filter "ProcessId=${childPid} OR ProcessId=${process.pid}" -ErrorAction SilentlyContinue | ForEach-Object { "$($_.ProcessId) $($_.CreationDate.ToUniversalTime().ToString('o'))" }`,
  ], { encoding: 'utf8', windowsHide: true, timeout: 5000 });
  const times = new Map((res.stdout || '').trim().split(/\r?\n/).map(line => line.split(' ')));
  return {
    childCreationTime: times.get(String(childPid)) || '',
    supervisorCreationTime: times.get(String(process.pid)) || '',
  };
}

export function checkProcessIdentity(pid, expectedCreationTime = '') {
  if (!isPidAliveFast(pid)) return 'exited';
  if (process.platform !== 'win32') return 'match';
  if (!expectedCreationTime) return 'unknown';
  const actual = getProcessCreationTime(pid);
  if (!actual) return 'unknown';
  return actual === expectedCreationTime ? 'match' : 'mismatch';
}

// Whether an existing record still owns/reserves its write paths.
export function isPathReserved(run) {
  if (!run || typeof run !== 'object') return false;
  // A failed termination keeps the paths reserved until the zombie is resolved.
  if (run.terminationFailed === true) return !(Number(run.childPid) > 0) || isPidAliveFast(run.childPid);
  if (!isActiveStatus(run.status)) return false;
  if (run.status === 'reserved' || run.status === 'queued') {
    return Number.isFinite(run.batchPid) && run.batchPid > 0 ? isPidAliveFast(run.batchPid) : false;
  }
  // starting / running / cancel_requested / finishing: never fall back to batchPid
  // (the batch coordinator must not be mistaken for the cancellation target).
  return isPidAliveFast(run.childPid) || isPidAliveFast(run.supervisorPid);
}

// -------------------------------------------------------------------- registry lock
//
// Zero-TOCTOU registry mutex: an atomically `mkdir`-ed directory whose lifetime is protected
// by a Windows kernel file handle to its FIXED sentinel `held`. While that fd is open, the
// kernel rejects every attempt by another process to rename the directory (EPERM/EBUSY) — so
// a stale-lock reclaimer can NEVER steal a live lock. Ownership is proven by the atomic
// `openSync(held, 'wx')`: if our directory was reclaimed during a >LOCK_STALE_AFTER_MS pause,
// the new holder's `held` makes that create fail with EEXIST and we back off without touching
// it. There is no token file to corrupt and no second reclaim lock to race.
const REGISTRY_LOCK_NAME = '.registry.lock'; // legacy artifact: enumeration exclusion only
const REGISTRY_RECLAIM_LOCK_NAME = '.registry.reclaim.lock'; // legacy artifact: exclusion only
const REGISTRY_LOCK_DIR_NAME = '.registry.lockdir';
const LOCK_TIMEOUT_MS = 10000;
const LOCK_STALE_AFTER_MS = 3000;
const LOCK_TRASH_PREFIX = `${REGISTRY_LOCK_DIR_NAME}.trash.`;

// Exact internal registry entries that must never be treated as a scope or a run file.
// Everything else (including legacy `_foo` / `.foo` scopes) stays visible so its active
// runs keep protecting their output paths.
export function isRegistryInternalEntry(name) {
  const n = String(name || '');
  if (!n) return false;
  if (n === '_groups') return true;
  if (n === REGISTRY_LOCK_NAME || n === REGISTRY_RECLAIM_LOCK_NAME) return true;
  if (n === REGISTRY_LOCK_DIR_NAME) return true;
  if (n.startsWith(LOCK_TRASH_PREFIX)) return true;
  return false;
}

// Synchronous sleep without a timer/promise (keeps withRegistryLock usable in sync code).
function sleepSync(ms) {
  try {
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, Math.max(1, ms));
  } catch {
    const end = Date.now() + Math.max(1, ms);
    while (Date.now() < end) { /* spin */ }
  }
}

let registryLockDepth = 0;

// Both stale reclaim and release can race a new generation. On Windows an open
// sentinel blocks the rename. Moving an empty directory before claim is safe:
// the contender must still win open('wx') before entering the critical section.
function retireLockDir(lockDir) {
  let trashDir;
  try {
    trashDir = `${lockDir}.trash.${process.pid}.${crypto.randomBytes(4).toString('hex')}`;
    fs.renameSync(lockDir, trashDir);
  } catch {
    return false; // Never fall back to deleting anything at the shared path.
  }
  try { fs.rmSync(trashDir, { recursive: true, force: true, maxRetries: 3 }); } catch {}
  return true;
}

// Exclusive registry lock. `fn` MUST be synchronous (all registry mutations are sync).
// Never run getProcessCreationTime / CIM calls inside the callback: holding the lock is
// strictly limited to short filesystem work.
export function withRegistryLock(fn, { timeoutMs = LOCK_TIMEOUT_MS } = {}) {
  if (typeof fn !== 'function') throw new Error('withRegistryLock requires a callback.');
  if (registryLockDepth > 0) {
    // Re-entrant call from this process: already exclusively owned.
    registryLockDepth += 1;
    try { return fn(); } finally { registryLockDepth -= 1; }
  }

  fs.mkdirSync(RUNS_DIR, { recursive: true });
  const lockDir = path.join(RUNS_DIR, REGISTRY_LOCK_DIR_NAME);
  // FIXED sentinel name (never per-process): a process whose directory was reclaimed while it
  // was paused must collide with the new holder's `held` instead of quietly creating its own.
  const heldPath = path.join(lockDir, 'held');
  const deadline = Date.now() + timeoutMs;
  let heldFd = -1;

  while (heldFd < 0) {
    // Deadline check lives at the TOP of every iteration: no reclaim branch, sleep or
    // `continue` can bypass it.
    if (Date.now() >= deadline) {
      throw new Error(`Timed out waiting ${timeoutMs}ms for registry lock: ${lockDir}`);
    }

    try {
      fs.mkdirSync(lockDir);
    } catch (err) {
      if (err?.code !== 'EEXIST') throw err;

      // Lock directory exists: only a stale one (by mtime) may be reclaimed.
      let stale = false;
      try {
        const st = fs.statSync(lockDir);
        stale = Date.now() - st.mtimeMs >= LOCK_STALE_AFTER_MS;
      } catch (statErr) {
        if (statErr?.code === 'ENOENT') continue; // released between mkdir and stat
      }

      if (stale && retireLockDir(lockDir)) continue;

      sleepSync(25);
      continue;
    }

    // We created the directory. Claim it by ATOMICALLY exclusive-creating the FIXED sentinel
    // name `held`: exactly one process can win this `openSync(..., 'wx')` per directory
    // generation. If we were paused >LOCK_STALE_AFTER_MS after our mkdir, another holder B
    // may have reclaimed this directory and created its own `held`:
    //   - EEXIST => B's `held` is already there; the directory AND the sentinel belong to B.
    //   - ENOENT => the directory was reclaimed right now.
    // In both cases we must NOT delete or modify anything: just back off and retry the
    // acquire loop (deadline still enforced at the top). KEEP the fd open for the entire
    // critical section — that handle is the kernel-level ownership proof.
    let opened = -1;
    try {
      opened = fs.openSync(heldPath, 'wx');
    } catch (openErr) {
      if (openErr?.code === 'EEXIST' || openErr?.code === 'ENOENT') {
        // Not ours (or gone): leave the other holder's directory/sentinel untouched.
        sleepSync(25);
        continue;
      }
      throw openErr;
    }
    try {
      fs.writeSync(opened, JSON.stringify({ pid: process.pid, acquiredAtMs: Date.now() }), 0, 'utf8');
    } catch {}
    heldFd = opened;
  }

  registryLockDepth += 1;
  try {
    return fn();
  } finally {
    registryLockDepth -= 1;
    // Reduce reclaim contention. A contender may already have observed a stale mtime.
    try { fs.utimesSync(lockDir, new Date(), new Date()); } catch {}
    try { fs.closeSync(heldFd); } catch {}
    retireLockDir(lockDir);
  }
}

// -------------------------------------------------------------------- registry io

function writeJsonAtomic(filePath, data) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  const tmp = `${filePath}.tmp.${process.pid}.${Date.now()}`;
  try {
    fs.writeFileSync(tmp, JSON.stringify(data, null, 2), 'utf8');
    let lastErr = null;
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        fs.renameSync(tmp, filePath);
        return;
      } catch (err) {
        lastErr = err;
        if (err?.code !== 'EPERM' && err?.code !== 'EBUSY' && err?.code !== 'EACCES') throw err;
      }
    }
    throw lastErr;
  } finally {
    try { if (fs.existsSync(tmp)) fs.unlinkSync(tmp); } catch {}
  }
}

function createJsonExclusive(filePath, data) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  const fd = fs.openSync(filePath, 'wx');
  try {
    fs.writeSync(fd, JSON.stringify(data, null, 2), 0, 'utf8');
    fs.closeSync(fd);
  } catch (err) {
    try { fs.closeSync(fd); } catch {}
    // Never leave a partially written reservation behind: callers only roll back
    // files they know were created successfully.
    try { fs.unlinkSync(filePath); } catch {}
    throw err;
  }
}

export function readRun(runId, scope = '') {
  try {
    const p = runFilePath(runId, scope);
    if (!fs.existsSync(p)) return null;
    return JSON.parse(fs.readFileSync(p, 'utf8'));
  } catch {
    return null;
  }
}

export function listScopes() {
  if (!fs.existsSync(RUNS_DIR)) return [];
  return fs.readdirSync(RUNS_DIR, { withFileTypes: true })
    // Exclude ONLY exact internal registry entries. Legacy `_foo` / `.foo` scope directories
    // stay visible so their runs keep protecting their output paths (and `.legacy.json`
    // archives under RUNS_DIR are not a scope at all).
    .filter((d) => d.isDirectory() && !isRegistryInternalEntry(d.name))
    .map((d) => d.name);
}

function readRunsFromDir(dirPath, scopeName) {
  if (!fs.existsSync(dirPath)) return [];
  let dirents;
  try { dirents = fs.readdirSync(dirPath, { withFileTypes: true }); } catch { return []; }
  const runs = [];
  for (const d of dirents) {
    // Only direct .json files in runs/<scope>/ — skip _groups/ (directory), legacy archives,
    // and registry lock artifacts. Arbitrary dot-prefixed legacy run files stay visible
    // (e.g. a legacy `.registry.review.json` run must keep protecting its output path;
    // internal lock entries never end in `.json`).
    if (!d.isFile()) continue;
    const f = d.name;
    if (!f.endsWith('.json')) continue;
    if (/\.prev-\d+\.json$/i.test(f)) continue;
    try {
      const data = JSON.parse(fs.readFileSync(path.join(dirPath, f), 'utf8'));
      if (data && data.runId) {
        if (!data.scope && scopeName) data.scope = scopeName;
        runs.push(data);
      }
    } catch {}
  }
  return runs;
}

export function listRuns({ scope = '', allScopes = false } = {}) {
  let runs = [];
  if (allScopes) {
    for (const s of listScopes()) {
      runs.push(...readRunsFromDir(path.join(RUNS_DIR, s), s));
    }
    // Also read any legacy flat json files directly under RUNS_DIR
    runs.push(...readRunsFromDir(RUNS_DIR, 'legacy'));
  } else {
    const targetScope = resolveScope(scope);
    runs = readRunsFromDir(path.join(RUNS_DIR, targetScope), targetScope);
  }
  runs.sort((a, b) => (b.startedAtMs || 0) - (a.startedAtMs || 0));
  return runs;
}

// -------------------------------------------------------------------- path conflict detection

// Resolve a path to a stable comparison key: absolute, symlink-resolved (through the
// nearest existing ancestor for not-yet-created files), lowercased on Windows.
export function normalizePathKey(p) {
  if (!p) return '';
  const raw = String(p);
  let abs;
  try { abs = path.resolve(raw); } catch { abs = raw; }
  let existing = abs;
  const tail = [];
  for (let guard = 0; guard < 128; guard++) {
    try {
      const real = fs.realpathSync(existing);
      const full = tail.length > 0 ? path.join(real, ...tail) : real;
      return process.platform === 'win32' ? full.toLowerCase() : full;
    } catch (err) {
      const code = err?.code;
      if (code !== 'ENOENT' && code !== 'ENOTDIR') break;
      const parent = path.dirname(existing);
      if (!parent || parent === existing) break;
      tail.unshift(path.basename(existing));
      existing = parent;
    }
  }
  const lexical = tail.length > 0 ? path.join(existing, ...tail) : existing;
  return process.platform === 'win32' ? lexical.toLowerCase() : lexical;
}

function writePathEntries(record) {
  const entries = [];
  if (!record || typeof record !== 'object') return entries;
  for (const field of ['outFile', 'traceFile', 'stderrFile']) {
    const raw = record[field];
    if (!raw) continue;
    const key = normalizePathKey(raw);
    if (!key) continue;
    entries.push({ field, raw: String(raw), key });
  }
  return entries;
}

export function collectWritePaths(record) {
  const seen = new Set();
  const out = [];
  for (const entry of writePathEntries(record)) {
    if (seen.has(entry.key)) continue;
    seen.add(entry.key);
    out.push(entry.key);
  }
  return out;
}

function specLabel(spec, index) {
  if (spec?.runId) return `"${spec.runId}"`;
  if (spec?.label) return `"${spec.label}"`;
  return `spec#${index + 1}`;
}

// Throws a descriptive Error when any write path is unsafe/duplicated.
// allowed same-record sharing: traceFile === stderrFile (codex shares stdout/stderr).
export function checkPathConflicts(specs, activeRuns = [], extraProtectedInputPaths = []) {
  const specList = Array.isArray(specs) ? specs.filter(Boolean) : [];
  const owners = new Map(); // normalized key -> { label, field, raw }
  const runsDirKey = normalizePathKey(RUNS_DIR);

  for (let i = 0; i < specList.length; i++) {
    const spec = specList[i];
    const label = specLabel(spec, i);
    const entries = writePathEntries(spec);

    const byKey = new Map();
    for (const entry of entries) {
      const list = byKey.get(entry.key) || [];
      list.push(entry);
      byKey.set(entry.key, list);
    }

    for (const [key, list] of byKey) {
      if (list.length > 1) {
        const fields = new Set(list.map((e) => e.field));
        const sharedStdio = fields.size === 2 && fields.has('traceFile') && fields.has('stderrFile');
        if (!sharedStdio) {
          throw new Error(`Path conflict: run ${label} declares ${list.map((e) => e.field).join(' + ')} to the same path (${list[0].raw}).`);
        }
      }
      const prev = owners.get(key);
      if (prev) {
        throw new Error(`Path conflict: run ${label} ${list[0].field} (${list[0].raw}) collides with run ${prev.label} ${prev.field} (${prev.raw}).`);
      }
      owners.set(key, { label, field: list[0].field, raw: list[0].raw });
    }
  }

  // Protected inputs declared by the specs themselves (outFile === promptFile, ...).
  const inputKeys = new Map(); // key -> { label, raw }
  for (let i = 0; i < specList.length; i++) {
    const spec = specList[i];
    const label = specLabel(spec, i);
    for (const field of ['promptFile', 'manifestFile']) {
      const raw = spec?.[field];
      if (!raw) continue;
      const key = normalizePathKey(raw);
      if (!key) continue;
      inputKeys.set(key, { label: `run ${label} ${field}`, raw: String(raw) });
    }
  }
  for (const extra of Array.isArray(extraProtectedInputPaths) ? extraProtectedInputPaths : []) {
    const raw = typeof extra === 'string' ? extra : (extra?.path || extra?.filePath || extra?.file || '');
    if (!raw) continue;
    const labelText = typeof extra === 'string'
      ? 'protected input'
      : (extra?.label || extra?.field || extra?.kind || 'protected input');
    const key = normalizePathKey(raw);
    if (!key) continue;
    inputKeys.set(key, { label: labelText, raw: String(raw) });
  }

  for (const [key, owner] of owners) {
    const hit = inputKeys.get(key);
    if (hit) {
      throw new Error(`Path conflict: run ${owner.label} ${owner.field} (${owner.raw}) would overwrite ${hit.label} (${hit.raw}).`);
    }
    if (runsDirKey && (key === runsDirKey || key.startsWith(`${runsDirKey}${path.sep}`))) {
      throw new Error(`Path conflict: run ${owner.label} ${owner.field} (${owner.raw}) is inside the run registry directory (${RUNS_DIR}).`);
    }
  }

  // Active reservations across ALL scopes.
  for (const existing of Array.isArray(activeRuns) ? activeRuns : []) {
    if (!existing || !isPathReserved(existing)) continue;
    const existingLabel = existing.runId ? `"${existing.runId}"` : 'existing run';
    for (const entry of writePathEntries(existing)) {
      const hit = owners.get(entry.key);
      if (hit) {
        throw new Error(`Path conflict: run ${hit.label} ${hit.field} (${hit.raw}) collides with active run ${existingLabel} ${entry.field} (${entry.raw}).`);
      }
    }
  }
  return true;
}

// -------------------------------------------------------------------- pulse

export function enrichRunPulse(run) {
  if (!run) return null;
  const now = Date.now();
  const status = run.status || 'unknown';
  const isTerminal = isTerminalStatus(status);

  let alive = false;
  let effectiveStatus = status;
  if (!isTerminal) {
    if (status === 'reserved' || status === 'queued') {
      alive = Number.isFinite(run.batchPid) && run.batchPid > 0 ? isPidAliveFast(run.batchPid) : false;
    } else {
      alive = isPidAliveFast(run.childPid) || isPidAliveFast(run.supervisorPid);
    }
    if (!alive) effectiveStatus = 'exited_unexpectedly';
  }

  const endMs = isTerminal ? (run.endedAtMs || now) : now;
  const elapsedSec = Math.max(0, Math.round((endMs - (run.startedAtMs || now)) / 1000));

  let lastActivityMs = run.lastActivityAtMs || run.startedAtMs || now;
  let traceBytes = run.traceBytes || 0;
  if (run.traceFile && fs.existsSync(run.traceFile)) {
    try {
      const st = fs.statSync(run.traceFile);
      traceBytes = st.size;
      if (st.mtimeMs > lastActivityMs) lastActivityMs = st.mtimeMs;
    } catch {}
  }
  const lastOutputAgeSec = Math.max(0, Math.round((now - lastActivityMs) / 1000));
  const stale = alive && lastOutputAgeSec >= STALE_THRESHOLD_SEC;

  return {
    ...run,
    alive,
    effectiveStatus,
    elapsedSec,
    lastOutputAgeSec,
    traceBytes,
    stale,
  };
}

// -------------------------------------------------------------------- reservation

function buildRunExistsError(record, scope, continuing) {
  const id = record.runId;
  const prev = readRun(id, scope);
  const prevPulse = prev ? enrichRunPulse(prev) : null;
  const makeExistsErr = (msg) => {
    const e = new Error(msg);
    e.code = 'RUN_ID_EXISTS';
    return e;
  };
  const suggestedId = `${id.slice(0, 62)}-2`;
  if (prevPulse && prevPulse.alive) {
    const labelPart = prev.label ? `, label="${prev.label}"` : '';
    return makeExistsErr(`Active RunId "${id}" is already running in scope "${scope}" (pid=${prev.childPid || prev.supervisorPid || prev.batchPid}${labelPart}). Choose a unique -RunId or omit -RunId to auto-generate one.`);
  }
  const prevStatus = prevPulse?.effectiveStatus || prev?.status || 'unknown';
  const endedMs = prev?.endedAtMs || 0;
  const endedAgo = endedMs ? `, ended ${formatDuration(Math.max(0, Math.round((Date.now() - endedMs) / 1000)))} ago` : '';
  if (continuing) {
    return makeExistsErr(`RunId "${id}" already exists in scope "${scope}" (status=${prevStatus}${endedAgo}). Pass a new -RunId (e.g. "${suggestedId}") or omit -RunId to auto-generate one.`);
  }
  const canContinue = Boolean(prev?.sessionId) && (!record.engine || !prev?.engine || prev.engine === record.engine);
  if (canContinue) {
    return makeExistsErr(`RunId "${id}" already exists in scope "${scope}" (status=${prevStatus}${endedAgo}). Start a new session with a new -RunId (e.g. "${suggestedId}"), continue the old session via -ContinueFrom "${id}" (with a new -RunId or omit -RunId), or omit -RunId to auto-generate a random one.`);
  }
  return makeExistsErr(`RunId "${id}" already exists in scope "${scope}" (status=${prevStatus}${endedAgo}). Start a new session with a new -RunId (e.g. "${suggestedId}") or omit -RunId to auto-generate a random one.`);
}

// Atomically reserve one or more run records (and optionally a group record).
// All-or-nothing: on any failure every file created by this call is unlinked.
export function reserveRuns(records, {
  scope = '',
  groupRecord = null,
  continuing = false,
  extraProtectedInputPaths = [],
} = {}) {
  const list = Array.isArray(records) ? records.filter(Boolean) : [];
  const resolvedScope = scope === 'legacy' ? 'legacy' : resolveScope(scope);
  if (list.length === 0) return { scope: resolvedScope, runPaths: [], groupPath: '' };

  ensureRunsDir(resolvedScope);

  // Pre-validate ids outside the lock (pure CPU, no IO).
  const seenIds = new Set();
  const prepared = list.map((record) => {
    const id = sanitizeRunId(record.runId);
    if (!id) throw new Error('RunId is required.');
    if (seenIds.has(id)) {
      const e = new Error(`Duplicate RunId "${id}" in reservation batch.`);
      e.code = 'RUN_ID_DUPLICATE';
      throw e;
    }
    seenIds.add(id);
    return { ...record, runId: id, scope: resolvedScope };
  });

  const group = groupRecord ? (() => {
    const gid = sanitizeGroupId(groupRecord.groupId);
    if (!gid) throw new Error('groupId is required for group reservation.');
    return { ...groupRecord, groupId: gid, scope: resolvedScope };
  })() : null;

  return withRegistryLock(() => {
    // Rollback stays INSIDE the lock: no other process can ever observe a partially
    // reserved (then rolled back) batch and make decisions from it.
    const created = [];
    let groupPath = '';
    try {
      if (group) {
        const gp = groupFilePath(group.groupId, resolvedScope);
        if (fs.existsSync(gp)) {
          const e = new Error(`GroupId "${group.groupId}" already exists in scope "${resolvedScope}" (${gp}).`);
          e.code = 'GROUP_EXISTS';
          throw e;
        }
      }

      // Scan once across all scopes.
      const activeRuns = listRuns({ allScopes: true });
      checkPathConflicts(prepared, activeRuns, extraProtectedInputPaths);

      // Session resume / branch conflicts are resolved atomically under the same lock:
      // two batches can never concurrently resume the same live session.
      const sessionOwners = new Map(); // `${engine}:${sessionId}` -> runId
      for (const record of prepared) {
        const sid = String(record.sessionId || '').trim();
        if (!sid) continue;
        const key = `${record.engine || ''}:${sid}`;
        if (sessionOwners.has(key)) {
          const e = new Error(`Duplicate session "${sid}" for engine "${record.engine}" in the same reservation batch (RunIds "${sessionOwners.get(key)}" and "${record.runId}").`);
          e.code = 'SESSION_DUPLICATE';
          throw e;
        }
        sessionOwners.set(key, record.runId);
      }
      for (const existing of activeRuns) {
        const sid = String(existing?.sessionId || '').trim();
        if (!sid) continue;
        const key = `${existing.engine || ''}:${sid}`;
        if (!sessionOwners.has(key)) continue;
        // Path reservation (NOT active-status) decides session ownership: a record marked
        // `error / terminationFailed` still owns its session while its harness is alive.
        if (!isPathReserved(existing)) continue;
        const e = new Error(`Session "${sid}" for engine "${existing.engine}" is already in use by active run "${existing.runId}" (scope "${existing.scope || '?'}"); cannot reserve "${sessionOwners.get(key)}".`);
        e.code = 'SESSION_IN_USE';
        throw e;
      }

      const runPaths = [];
      for (const record of prepared) {
        const p = runFilePath(record.runId, resolvedScope);
        try {
          createJsonExclusive(p, record);
        } catch (err) {
          if (err?.code === 'EEXIST') throw buildRunExistsError(record, resolvedScope, continuing);
          throw err;
        }
        created.push(p);
        runPaths.push(p);
      }

      if (group) {
        groupPath = groupFilePath(group.groupId, resolvedScope);
        const nowMs = Date.now();
        const groupData = {
          ...group,
          createdAtMs: Number.isFinite(group.createdAtMs) ? group.createdAtMs : nowMs,
          updatedAtMs: nowMs,
        };
        try {
          createJsonExclusive(groupPath, groupData);
        } catch (err) {
          if (err?.code === 'EEXIST') {
            const e = new Error(`GroupId "${group.groupId}" already exists in scope "${resolvedScope}".`);
            e.code = 'GROUP_EXISTS';
            throw e;
          }
          throw err;
        }
        created.push(groupPath);
      }

      return { scope: resolvedScope, runPaths, groupPath };
    } catch (err) {
      // Roll back ONLY what this call created, newest first — still holding the lock.
      for (let i = created.length - 1; i >= 0; i--) {
        try { fs.unlinkSync(created[i]); } catch {}
      }
      throw err;
    }
  });
}

export function registerRun(record, { continuing = false } = {}) {
  const scope = record.scope === 'legacy' ? 'legacy' : resolveScope(record.scope || '');
  const res = reserveRuns([record], { scope, continuing });
  return res.runPaths[0];
}

// -------------------------------------------------------------------- update

// Shared status-transition policy used by both updateRun() and the atomic
// updateRunCas(). `allowTerminalOverwrite` exists only for the terminationFailed
// upgrade path: a surviving harness must be able to flip a terminal `ok/error`
// record into `termination_failed` while keeping its paths reserved.
export function applyRunPatch(cur, patch, opts = {}) {
  const options = opts && typeof opts === 'object' ? opts : {};
  const {
    ifStartedAtMs = 0,
    allowedCurrentStatuses = null,
    expectedBatchInstanceId = '',
    checkGroupNotCancelled = false,
    allowTerminalOverwrite = false,
    requireBatchAlive = false,
  } = options;

  if (options.expectedBatchInstanceId !== undefined && (cur.batchInstanceId || '') !== expectedBatchInstanceId) {
    return { next: cur, updated: false, reason: 'batch_instance_mismatch' };
  }
  if (options.preserveTerminationFailure && cur.terminationFailed && !patch?.terminationFailed) {
    return { next: cur, updated: false, reason: 'termination_failed' };
  }
  if (ifStartedAtMs && cur.startedAtMs !== ifStartedAtMs) {
    return { next: cur, updated: false, reason: 'started_at_mismatch' };
  }
  if (requireBatchAlive) {
    // A reservation is only claimable while the coordinator that created it is alive.
    // Without this check a worker that outlives its batch could still claim a reservation
    // whose write paths are no longer protected.
    const batchPid = Number(cur.batchPid);
    if (!Number.isFinite(batchPid) || batchPid <= 0 || !isPidAliveFast(batchPid)) {
      return { next: cur, updated: false, reason: 'batch_dead' };
    }
  }
  if (allowedCurrentStatuses) {
    const allowed = allowedCurrentStatuses instanceof Set
      ? allowedCurrentStatuses
      : new Set(Array.isArray(allowedCurrentStatuses) ? allowedCurrentStatuses : [allowedCurrentStatuses]);
    if (!allowed.has(cur.status || '')) {
      return { next: cur, updated: false, reason: 'status_mismatch' };
    }
  }
  if (checkGroupNotCancelled) {
    const gid = String(cur.group || cur.groupId || '').trim();
    if (gid) {
      const group = readGroup(gid, cur.scope === 'legacy' ? 'legacy' : (cur.scope || ''));
      if (group?.cancelRequested === true) {
        return { next: cur, updated: false, reason: 'group_cancelled' };
      }
    }
  }

  const next = { ...cur, ...(patch && typeof patch === 'object' ? patch : {}) };
  const curStatus = cur.status || '';
  let patchStatus = next.status || '';

  if (!patchStatus && curStatus) {
    // Never let an empty patch value clear the lifecycle state.
    next.status = curStatus;
    patchStatus = curStatus;
  }

  if (patchStatus && curStatus) {
    if (isTerminalStatus(curStatus) && patchStatus !== curStatus && !allowTerminalOverwrite) {
      // Terminal -> anything else is rejected (heartbeats must never resurrect a finished
      // run, and terminal -> different terminal must not silently rewrite history).
      return { next: cur, updated: false, reason: 'terminal_status_locked' };
    }
    if (curStatus === 'cancel_requested' && isTerminalStatus(patchStatus)) {
      if (next.terminationFailed) {
        Object.assign(next, { status: 'error', errorKind: 'termination_failed', exitCode: next.exitCode || 1 });
      } else {
        Object.assign(next, { status: 'cancelled', errorKind: 'cancelled', exitCode: 130 });
      }
    }
    if (curStatus === 'cancel_requested' && isActiveStatus(patchStatus)) {
      // Heartbeats / finishing transitions must not clobber a pending cancel.
      next.status = 'cancel_requested';
    }
  }

  next.scope = cur.scope || next.scope;
  next.updatedAtMs = Date.now();
  return { next, updated: true, reason: '' };
}

export function updateRun(runId, patch, scope = '', opts = {}) {
  const s = scope === 'legacy' ? 'legacy' : resolveScope(scope);
  return withRegistryLock(() => {
    const cur = readRun(runId, s);
    if (!cur) return null;
    const { next, updated } = applyRunPatch(cur, patch, opts);
    if (!updated) return next;
    if (!next.scope) next.scope = s;
    writeJsonAtomic(runFilePath(runId, s), next);
    return next;
  });
}

// Atomic compare-and-set under the registry lock. Returns `{ updated, run, reason }`
// so race-sensitive callers (worker claim, cancellation) can distinguish "someone else
// already moved the state" from "our patch won".
export function updateRunCas(runId, patch, scope = '', opts = {}) {
  const s = scope === 'legacy' ? 'legacy' : resolveScope(scope);
  return withRegistryLock(() => {
    const cur = readRun(runId, s);
    if (!cur) return { updated: false, run: null, reason: 'not_found' };
    const { next, updated, reason } = applyRunPatch(cur, patch, opts);
    if (!updated) return { updated: false, run: cur, reason };
    if (!next.scope) next.scope = s;
    writeJsonAtomic(runFilePath(runId, s), next);
    return { updated: true, run: next, reason: '' };
  });
}

// -------------------------------------------------------------------- prune

function groupIdFromRun(run) {
  if (!run || typeof run !== 'object') return '';
  const raw = run.group || run.groupId || '';
  return String(raw || '').trim();
}

function groupKeyOf(run, scopeName) {
  const gid = groupIdFromRun(run);
  return gid ? `${scopeName}::${gid}` : '';
}

export function pruneOldRuns(maxFinished = MAX_FINISHED_RUNS, { scopes = null } = {}) {
  if (!fs.existsSync(RUNS_DIR)) return;
  const limit = Number.isFinite(maxFinished) && maxFinished >= 0 ? maxFinished : MAX_FINISHED_RUNS;
  const scopeFilter = Array.isArray(scopes) && scopes.length > 0
    ? new Set(scopes.map((s) => (s === 'legacy' ? 'legacy' : sanitizeScope(s))))
    : null;

  const entries = []; // { full, data, scope, groupKey }
  const corruptRunFiles = [];
  const scanRuns = (dirPath, scopeName) => {
    if (!fs.existsSync(dirPath)) return;
    let dirents;
    try { dirents = fs.readdirSync(dirPath, { withFileTypes: true }); } catch { return; }
    for (const d of dirents) {
      if (!d.isFile()) continue; // skips _groups/
      const f = d.name;
      if (!f.endsWith('.json')) continue;
      if (/\.prev-\d+\.json$/.test(f)) continue;
      const full = path.join(dirPath, f);
      try {
        const data = JSON.parse(fs.readFileSync(full, 'utf8'));
        if (!data || typeof data !== 'object') continue;
        entries.push({ full, data, scope: scopeName, groupKey: groupKeyOf(data, scopeName) });
      } catch {
        corruptRunFiles.push(full);
      }
    }
  };

  const allScopes = listScopes();
  if (!scopeFilter || scopeFilter.has('legacy')) scanRuns(RUNS_DIR, 'legacy');
  for (const s of allScopes) {
    if (scopeFilter && !scopeFilter.has(s)) continue;
    scanRuns(path.join(RUNS_DIR, s), s);
  }

  for (const full of corruptRunFiles) {
    try {
      if (Date.now() - fs.statSync(full).mtimeMs > 60000) fs.unlinkSync(full);
    } catch {}
  }

  // Group metadata files (for status-based protection + cleanup).
  const groupFiles = [];
  const corruptGroupFiles = [];
  const scanGroups = (dirPath, scopeName) => {
    if (!fs.existsSync(dirPath)) return;
    let dirents;
    try { dirents = fs.readdirSync(dirPath, { withFileTypes: true }); } catch { return; }
    for (const d of dirents) {
      if (!d.isFile() || !d.name.endsWith('.json')) continue;
      const full = path.join(dirPath, d.name);
      const fallbackId = d.name.slice(0, -5);
      try {
        const data = JSON.parse(fs.readFileSync(full, 'utf8'));
        groupFiles.push({
          full,
          scope: scopeName,
          groupId: (data && typeof data === 'object' && data.groupId) ? String(data.groupId) : fallbackId,
          data: (data && typeof data === 'object') ? data : {},
        });
      } catch {
        corruptGroupFiles.push(full);
      }
    }
  };
  if (!scopeFilter || scopeFilter.has('legacy')) scanGroups(path.join(RUNS_DIR, '_groups'), 'legacy');
  for (const s of allScopes) {
    if (scopeFilter && !scopeFilter.has(s)) continue;
    scanGroups(path.join(RUNS_DIR, s, '_groups'), s);
  }

  // Probe outside the lock. Queued members often share the same coordinator.
  const identities = new Map();
  const gone = (pid, creationTime, record) => {
    if (!isPidAliveFast(pid)) return true;
    if (!creationTime || (!record.terminationFailed &&
        Date.now() - (record.startedAtMs || record.createdAtMs || 0) < 60000)) return false;
    const key = `${pid}:${creationTime}`;
    if (!identities.has(key)) identities.set(key, checkProcessIdentity(pid, creationTime));
    return ['exited', 'mismatch'].includes(identities.get(key));
  };
  const recover = (entry, patch) => {
    try {
      withRegistryLock(() => {
        const current = JSON.parse(fs.readFileSync(entry.full, 'utf8'));
        // A claim, heartbeat, cancellation or ID reuse invalidates the probe.
        if (JSON.stringify(current) !== JSON.stringify(entry.data)) {
          entry.data = current;
          return;
        }
        const next = { ...current, ...patch, updatedAtMs: Date.now() };
        writeJsonAtomic(entry.full, next);
        entry.data = next;
        entry.recovered = true;
      });
    } catch {} // Best effort, retry on the next prune.
  };
  for (const entry of entries) {
    const r = entry.data;
    const patch = {};
    if (r.terminationFailed && Number(r.childPid) > 0 && gone(r.childPid, r.childCreationTime, r)) {
      patch.terminationFailed = false;
    }
    if (isActiveStatus(r.status)) {
      const isGhost = ['queued', 'reserved'].includes(r.status)
        ? gone(r.batchPid, r.batchCreationTime, r)
        : (
            (!r.childPid || r.childExited || gone(r.childPid, r.childCreationTime, r)) &&
            (!r.supervisorPid || gone(r.supervisorPid, r.supervisorCreationTime, r))
          );
      if (isGhost) {
        patch.status = 'exited_unexpectedly';
        patch.endedAtMs = Date.now();
      }
    }
    if (Object.keys(patch).length) recover(entry, patch);
  }
  for (const entry of groupFiles) {
    const g = entry.data;
    if (g.status === 'running' && gone(g.batchPid, g.batchCreationTime, g)) {
      recover(entry, { status: 'exited_unexpectedly', endedAtMs: Date.now() });
    }
  }

  // Active groups: at least one live non-terminal member, or group record still active.
  const activeGroups = new Set();
  for (const e of entries) {
    if (!e.groupKey) continue;
    if (isActiveStatus(e.data.status) && isPathReserved(e.data)) activeGroups.add(e.groupKey);
  }
  for (const g of groupFiles) {
    if (isActiveStatus(g.data.status)) activeGroups.add(`${g.scope}::${g.groupId}`);
  }

  // Finished / orphaned runs, excluding every member of an active group.
  const finishedEntries = [];
  for (const e of entries) {
    if (isActiveStatus(e.data.status) || isPathReserved(e.data)) continue;
    if (e.groupKey && activeGroups.has(e.groupKey)) continue;
    finishedEntries.push({
      full: e.full, scope: e.scope,
      ts: e.data.endedAtMs || e.data.updatedAtMs || e.data.startedAtMs || 0,
      startedAtMs: e.data.startedAtMs || 0,
    });
  }

  finishedEntries.sort((a, b) => b.ts - a.ts);
  // Reserve the newest 20 per scope first, then fill remaining slots globally.
  // Scope minima take precedence if they exceed the global budget.
  const counts = new Map();
  const overflow = [];
  for (const entry of finishedEntries) {
    const count = counts.get(entry.scope) || 0;
    if (count < Math.min(20, limit)) counts.set(entry.scope, count + 1);
    else overflow.push(entry);
  }
  const protectedCount = finishedEntries.length - overflow.length;
  const deleted = new Set();
  for (const entry of overflow.slice(Math.max(0, limit - protectedCount))) {
    try {
      // Re-verify before deleting to avoid removing a concurrently reused RunId.
      const latest = JSON.parse(fs.readFileSync(entry.full, 'utf8'));
      if (!isPathReserved(latest) && (latest.startedAtMs || 0) === entry.startedAtMs) {
        fs.unlinkSync(entry.full);
        deleted.add(entry.full);
      }
    } catch {}
  }

  // Group cleanup: drop finished group metadata once no members remain.
  const remainingGroupMembers = new Map();
  for (const e of entries) {
    if (deleted.has(e.full) || !e.groupKey) continue;
    remainingGroupMembers.set(e.groupKey, (remainingGroupMembers.get(e.groupKey) || 0) + 1);
  }
  for (const g of groupFiles) {
    const key = `${g.scope}::${g.groupId}`;
    if (activeGroups.has(key) || g.recovered) continue;
    if ((remainingGroupMembers.get(key) || 0) === 0) {
      try { fs.unlinkSync(g.full); } catch {}
    }
  }
  for (const full of corruptGroupFiles) {
    try {
      if (Date.now() - fs.statSync(full).mtimeMs > 60000) fs.unlinkSync(full);
    } catch {}
  }

  // Clean up empty _groups/ and scope directories.
  const cleanupScope = (dirPath) => {
    try {
      const gdir = path.join(dirPath, '_groups');
      if (fs.existsSync(gdir) && fs.readdirSync(gdir).length === 0) fs.rmdirSync(gdir);
    } catch {}
    try {
      if (fs.existsSync(dirPath) && fs.readdirSync(dirPath).length === 0) fs.rmdirSync(dirPath);
    } catch {}
  };
  if (!scopeFilter || scopeFilter.has('legacy')) {
    try {
      const legacyGroups = path.join(RUNS_DIR, '_groups');
      if (fs.existsSync(legacyGroups) && fs.readdirSync(legacyGroups).length === 0) fs.rmdirSync(legacyGroups);
    } catch {}
  }
  for (const s of allScopes) {
    if (scopeFilter && !scopeFilter.has(s)) continue;
    cleanupScope(path.join(RUNS_DIR, s));
  }
}

// -------------------------------------------------------------------- formatting

export function formatDuration(sec) {
  if (!Number.isFinite(sec) || sec < 0) return '0s';
  if (sec < 60) return `${sec}s`;
  const m = Math.floor(sec / 60);
  const s = sec % 60;
  if (m < 60) return `${m}m${String(s).padStart(2, '0')}s`;
  const h = Math.floor(m / 60);
  const rm = m % 60;
  return `${h}h${String(rm).padStart(2, '0')}m`;
}

export function formatPulseLine(pulse) {
  const parts = [
    `run=${pulse.runId}`,
    ...(pulse.label ? [`label="${pulse.label}"`] : []),
    `engine=${pulse.engine}`,
    `alive=${pulse.alive}`,
    `status=${pulse.effectiveStatus}`,
    `elapsed=${formatDuration(pulse.elapsedSec)}`,
    `lastOutput=${formatDuration(pulse.lastOutputAgeSec)} ago`,
  ];
  if (pulse.stale) parts.push('stale=true');
  if (pulse.sessionId) parts.push(`session=${pulse.sessionId}`);
  return `[ask-pulse] ${parts.join(' | ')}`;
}

export function formatRunsSummary(runs, { runningOnly = false, limit = 12 } = {}) {
  const enriched = runs.map(enrichRunPulse).filter(Boolean);
  const filtered = runningOnly ? enriched.filter((r) => r.alive) : enriched.slice(0, limit);
  if (filtered.length === 0) {
    return runningOnly ? '(no running subagents)' : '(no recorded subagent runs)';
  }
  return filtered.map((r) => {
    const labelStr = r.label ? ` | label="${r.label}"` : '';
    const staleStr = r.stale ? ' | stale=true' : '';
    const sessStr = r.sessionId ? ` | session=${r.sessionId}` : '';
    return `- ${r.runId} | ${r.effectiveStatus} (alive=${r.alive}) | ${r.engine} | elapsed=${formatDuration(r.elapsedSec)} | lastOutput=${formatDuration(r.lastOutputAgeSec)} ago${staleStr}${labelStr}${sessStr}`;
  }).join('\n');
}

export function readSafeTraceTail(traceFile, { engine = '', maxLines = 15, maxBytes = 2048 } = {}) {
  if (!traceFile || !fs.existsSync(traceFile)) return '';
  const stat = fs.statSync(traceFile);
  if (stat.size === 0) return '';
  const readSize = Math.min(stat.size, 16384);
  const startOffset = Math.max(0, stat.size - readSize);
  const buf = Buffer.alloc(readSize);
  const fd = fs.openSync(traceFile, 'r');
  try {
    fs.readSync(fd, buf, 0, readSize, startOffset);
  } finally {
    fs.closeSync(fd);
  }

  // Skip leading incomplete UTF-8 continuation bytes (0x80..0xBF) if we started mid-file
  let sliceStart = 0;
  if (startOffset > 0) {
    while (sliceStart < buf.length && (buf[sliceStart] & 0xc0) === 0x80) {
      sliceStart++;
    }
  }
  let text = buf.subarray(sliceStart).toString('utf8');
  // Drop potentially truncated first line if we started mid-file
  if (startOffset > 0) {
    const firstNl = text.indexOf('\n');
    if (firstNl >= 0) text = text.slice(firstNl + 1);
  }

  let lines = text.split(/\r?\n/).filter((l) => l.trim().length > 0);
  if (engine === 'opencode') {
    const formatted = [];
    for (const line of lines) {
      try {
        const ev = JSON.parse(line);
        if (!ev || typeof ev !== 'object') continue;
        if (ev.type === 'tool_use') {
          const tool = ev.part?.tool || ev.part?.name || 'tool';
          const status = ev.part?.state?.status || '';
          const title = ev.part?.state?.title || '';
          const input = ev.part?.state?.input ? JSON.stringify(ev.part.state.input).slice(0, 140) : '';
          formatted.push(`[tool:${tool}${status ? `:${status}` : ''}] ${title || input}`);
        } else if (ev.type === 'text' && ev.part?.text) {
          formatted.push(`[text] ${String(ev.part.text).replace(/\s+/g, ' ').slice(0, 180)}`);
        } else if (ev.type === 'step_finish') {
          formatted.push(`[step_finish] reason=${ev.part?.reason || 'unknown'}`);
        } else if (ev.type === 'error') {
          formatted.push(`[error] ${JSON.stringify(ev.error || ev).slice(0, 180)}`);
        }
      } catch {
        // Skip incomplete trailing JSONL line
      }
    }
    lines = formatted;
  } else if (engine === 'agy') {
    const safeOneLine = (val, maxLen = 180) => {
      if (typeof val !== 'string' && typeof val !== 'number' && typeof val !== 'boolean') return '';
      return String(val).replace(/\s+/g, ' ').trim().slice(0, maxLen);
    };
    const formatted = [];
    for (const line of lines) {
      let ev;
      try {
        ev = JSON.parse(line);
      } catch {
        // Skip incomplete trailing JSONL line
        continue;
      }
      if (!ev || typeof ev !== 'object') continue;
      if (ev.event === 'init') {
        formatted.push(`[init] model=${safeOneLine(ev.init?.model, 80) || '?'} cwd=${safeOneLine(ev.init?.cwd, 120) || '?'}`);
        continue;
      }
      if (ev.event === 'error') {
        const msg = safeOneLine(typeof ev.error === 'string' ? ev.error : ev.error?.message, 180) || JSON.stringify(ev.error || ev).slice(0, 180);
        formatted.push(`[error] ${msg}`);
        continue;
      }
      const step = ev.step_update;
      if (step && typeof step === 'object') {
        const state = safeOneLine(step.state, 32);
        const type = safeOneLine(step.step_type, 32);
        if (type === 'tool') {
          const toolName = safeOneLine(step.tool_name || step.tool_info?.name, 64) || 'tool';
          if (state === 'ERROR') {
            const msg = safeOneLine(step.tool_info?.error?.message, 180);
            formatted.push(`[tool:error:${toolName}] ${msg}`);
          } else if (state === 'ACTIVE') {
            let params = '';
            try { params = step.tool_info?.parameters ? JSON.stringify(step.tool_info.parameters).replace(/\s+/g, ' ').slice(0, 140) : ''; } catch {}
            formatted.push(`[tool:${toolName}] ${params}`);
          }
        } else if (type === 'agent_response') {
          const delta = safeOneLine(step.text_delta, 180);
          if (delta) formatted.push(`[text] ${delta}`);
        }
        continue;
      }
      if (ev.event === 'result') {
        const r = ev.result && typeof ev.result === 'object' ? ev.result : {};
        const tok = typeof r.usage?.total_tokens === 'number' ? r.usage.total_tokens : '?';
        const errText = safeOneLine(r.error, 120);
        const errPart = errText ? ` error=${errText}` : '';
        formatted.push(`[result] status=${safeOneLine(r.status, 32) || '?'} turns=${typeof r.num_turns === 'number' ? r.num_turns : '?'} tokens=${tok}${errPart}`);
      }
    }
    lines = formatted;
  }

  lines = lines.slice(-maxLines);
  // Enforce UTF-8 byte budget from the end so the newest lines are preserved
  const kept = [];
  let usedBytes = 0;
  for (let i = lines.length - 1; i >= 0; i--) {
    let line = lines[i];
    let bLen = Buffer.byteLength(line, 'utf8') + 1;
    if (usedBytes + bLen > maxBytes) {
      if (kept.length === 0) {
        // Trim single overly long line safely by Unicode code points
        let chars = Array.from(line);
        while (chars.length > 0 && Buffer.byteLength(chars.join(''), 'utf8') > maxBytes - 4) {
          chars = chars.slice(0, -Math.max(1, Math.floor(chars.length * 0.1)));
        }
        kept.unshift(`${chars.join('')}...`);
      }
      break;
    }
    kept.unshift(line);
    usedBytes += bLen;
  }
  return kept.join('\n');
}
