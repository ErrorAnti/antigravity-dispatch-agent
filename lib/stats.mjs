const normalize = value => typeof value === 'string' ? value.trim().toLowerCase() : '';

export function bucketKey(record) {
  const engine = normalize(record.engine);
  let model = normalize(record.model);
  let effort = normalize(record.effort);
  const { mode } = record;
  if (engine === 'codex') {
    const suffix = model.match(/\((none|minimal|low|medium|high|xhigh)\)$/);
    if (suffix) model = model.slice(0, suffix.index).trimEnd();
    effort ||= suffix?.[1] || 'low';
  }
  if (engine === 'opencode') effort = '';
  if (!engine || !model || !['read', 'write'].includes(mode)) return null;
  return JSON.stringify([engine, model, effort, mode]);
}

export function percentile(sorted, p) {
  return sorted[Math.ceil(sorted.length * p) - 1];
}

export function estimateRemaining(run, buckets, nowMs) {
  const { n = 0, p50: p50Ms, p80: p80Ms } = buckets.get(bucketKey(run)) ?? {};
  if (n < 3 || !Number.isFinite(run.startedAtMs)) return { kind: 'unknown', n };
  const elapsed = Math.max(0, nowMs - run.startedAtMs);
  if (elapsed < p50Ms) {
    return { kind: 'normal', p50Ms, p80Ms, remP50Ms: p50Ms - elapsed, remP80Ms: p80Ms - elapsed };
  }
  if (elapsed < p80Ms) return { kind: 'tail', p50Ms, p80Ms, remP80Ms: p80Ms - elapsed };
  return { kind: 'over_p80', p50Ms, p80Ms, overMs: elapsed - p80Ms };
}

export function durationStats(records, filters = {}) {
  const wanted = ['engine', 'model', 'effort', 'mode'].map(field => normalize(filters[field]));
  const buckets = new Map();
  for (const r of records) {
    if (r?.status !== 'ok' || r.terminationFailed || !Number.isFinite(r.durationMs) || r.durationMs <= 0) continue;
    const key = bucketKey(r);
    if (!key) continue;
    if (!buckets.has(key)) {
      const fields = JSON.parse(key);
      if (wanted.some((value, i) => value && value !== fields[i])) continue;
      const [engine, model, effort, mode] = fields;
      buckets.set(key, { engine, model, effort, mode, times: [], retried: 0 });
    }
    const bucket = buckets.get(key);
    bucket.times.push(r.durationMs);
    if (r.networkRetries > 0) bucket.retried++;
  }
  return Array.from(buckets.values(), ({ times, ...bucket }) => {
    times.sort((a, b) => a - b);
    const n = times.length;
    return {
      ...bucket, n, p50: percentile(times, 0.5),
      ...(n >= 3 ? { p80: percentile(times, 0.8) } : {}),
      confidence: n < 3 ? 'insufficient' : n < 10 ? 'low' : 'normal',
    };
  }).sort((a, b) => a.p50 - b.p50);
}
