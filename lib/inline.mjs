// Snapshot sizes and budgets use JavaScript UTF-16 code units.
export function normalizeText(text) {
  const raw = String(text ?? '').replace(/\r\n?/g, '\n').trim();
  return { raw, chars: raw.length, lines: raw ? raw.split('\n').length : 0 };
}

export function safePrefix(text, maxChars, maxLines = Infinity) {
  if (maxChars <= 0 || maxLines <= 0) return '';
  let part = text.slice(0, maxChars);
  if (/[\uD800-\uDBFF]$/.test(part)) part = part.slice(0, -1);
  return part.split('\n').slice(0, maxLines).join('\n');
}

export function safeSuffix(text, maxChars, maxLines = Infinity) {
  if (maxChars <= 0 || maxLines <= 0) return '';
  let part = text.slice(-maxChars);
  if (/^[\uDC00-\uDFFF]/.test(part)) part = part.slice(1);
  return part.split('\n').slice(-maxLines).join('\n');
}

// Keep source indices so fenced examples cannot delimit a real summary.
function* outside(lines) {
  let fence = '';
  for (const [i, line] of lines.entries()) {
    const mark = line.trim();
    if (fence) {
      if (mark.startsWith(fence) && /^(?:`+|~+)$/.test(mark)) fence = '';
      continue;
    }
    fence = mark.match(/^(`{3,}|~{3,})/)?.[0] || '';
    if (!fence) yield [i, mark];
  }
}

export function extractVerdict(text) {
  let value = '';
  for (const [, line] of outside(normalizeText(text).raw.split('\n'))) {
    const plain = line.startsWith('**') && line.endsWith('**') ? line.slice(2, -2) : line;
    const match = plain.match(/^[ \t]*VERDICT[ \t]*[:：][ \t]*(PASS|FAIL|BLOCKED)[ \t]*$/i);
    if (!match) continue;
    const next = match[1].toUpperCase();
    if (value && value !== next) return '';
    value = next;
  }
  return value;
}

export function extractSummary(text) {
  return findSummary(text)?.text || '';
}

function findSummary(text) {
  const lines = normalizeText(text).raw.split('\n');
  const block = (start, end) => {
    const source = lines.slice(start, end).join('\n').trim();
    const text = safePrefix(source, 1200, 20).trimEnd();
    return text ? { text, clipped: text !== source } : null;
  };
  let start = -1, heading = '', bodyStart = 0;
  const found = new Map();
  function finishHeading(end) {
    if (heading && !found.get(heading)) found.set(heading, block(bodyStart, end));
  }
  for (const [i, line] of outside(lines)) {
    if (/^<!--\s*summary\s*-->$/i.test(line)) start = i + 1;
    if (start >= 0 && /^<!--\s*\/summary\s*-->$/i.test(line)) {
      const summary = block(start, i);
      if (summary) return summary;
      start = -1;
    }
    if (/^#{1,2}(?:\s|$)/.test(line)) {
      finishHeading(i);
      heading = line.match(/^##\s+(summary|摘要)$/i)?.[1].toLowerCase() || '';
      bodyStart = i + 1;
    }
  }
  finishHeading(lines.length);
  return found.get('summary') || found.get('摘要') || '';
}

export function buildInlineSnapshot(text) {
  const { raw, chars, lines } = normalizeText(text);
  const base = { verdict: extractVerdict(raw), finalTextChars: chars, finalTextLines: lines,
    inlineTail: '', bodyTruncatedByCap: chars > 2000 || lines > 40 };
  if (!base.bodyTruncatedByCap) return { ...base, inlineKind: 'full', inlineBody: raw };
  const summary = findSummary(raw);
  if (summary) return { ...base, inlineKind: 'summary', inlineBody: summary.text, summaryClipped: summary.clipped };
  const head = safePrefix(raw, 420, 7).trimEnd();
  return { ...base, inlineKind: 'head-tail', inlineBody: head,
    inlineTail: safeSuffix(raw.slice(head.length), 780, 13).trimStart() };
}

export function renderInlineSnapshot(snapshot, { maxChars = 2000, maxLines = 40 } = {}) {
  const { inlineKind, inlineBody: body = '', inlineTail: tail = '' } = snapshot;
  if (inlineKind === 'head-tail') {
    const single = snapshot.finalTextLines === 1 || maxLines < 3;
    const marker = single ? '…[omitted]…' : '\n[…]\n';
    const chars = maxChars - marker.length;
    const lines = single ? 2 : maxLines - 1;
    const headChars = Math.max(Math.floor(chars * .35), chars - tail.length);
    const headLines = Math.max(1, Math.floor(lines * .35), lines - tail.split('\n').length);
    const head = safePrefix(body, headChars, headLines).trimEnd();
    const end = safeSuffix(tail, chars - head.length, lines - head.split('\n').length).trimStart();
    const text = head && end && maxLines > 0 ? head + marker + end : safeSuffix(tail || body, maxChars, maxLines);
    return { text, label: 'truncated', truncated: true };
  }
  const text = safePrefix(body, maxChars, maxLines).trimEnd();
  const clipped = text !== body || snapshot.summaryClipped === true;
  const truncated = snapshot.bodyTruncatedByCap === true || clipped;
  const label = inlineKind === 'summary' && !clipped ? 'summary' : truncated ? 'truncated' : 'full';
  return { text, label, truncated };
}

export function buildErrorTail(text) {
  return safeSuffix(normalizeText(text).raw, 1200, 8).trimStart();
}

export function truncationNote(snapshot) {
  return `[truncated: ${snapshot.finalTextChars} chars / ${snapshot.finalTextLines} lines]`;
}
