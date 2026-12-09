// The query engine: hash the query, read its 3 LSH buckets, re-rank the candidates, keep a diverse top 50 and
// chart the best 12 with what followed them.
import * as S from './shape.js';

const TF = {
  // gap, period: days (1d) or minutes (1m). known: how long after a window ends its outcome is known (20 trading
  // days fit in 35 calendar days).
  '1d': { L: 40, H: 20, gap: 30, period: 10, known: 35 },
  '1m': { L: 60, H: 30, gap: 1440, period: 60, known: 30 },
};

const iso = (day) => new Date(day * 864e5).toISOString().slice(0, 10);
const ymd = (t) => iso(Math.floor(t / 1440)).replaceAll('-', '');

function label(tf, t) {
  if (tf === '1d') return iso(t);
  const pad = (n) => String(n).padStart(2, '0');
  return `${iso(Math.floor(t / 1440))} ${pad(Math.floor((t % 1440) / 60))}:${pad(t % 60)}`;
}

function quantile(sorted, p) {
  const x = p * (sorted.length - 1), i = Math.floor(x);
  return sorted[i] + ((sorted[i + 1] ?? sorted[i]) - sorted[i]) * (x - i);
}

/** The meta rows the batch layer writes, plus a symbol -> id index. */
export async function loadMeta(db) {
  const keys = ['symbols', 'params', 'lastSession1m', 'ml'];
  const rows = await Promise.all(keys.map((k) => db.cached('meta', k)));
  const meta = Object.fromEntries(keys.map((k, i) => [k, rows[i] && JSON.parse(rows[i]['f:json'])]));
  return { ...meta, index: new Map(meta.symbols.map((s, i) => [s, i])) };
}

/** 1d: a symbol's closes and day numbers. 1m: one session's minute closes. */
async function series(db, tf, key) {
  const row = await db.cached(tf === '1d' ? 'series1d' : 'day1m', key);
  return row && { x: S.floats(row['f:c']), d: row['f:d'] && S.ints(row['f:d']) };
}

/** A window's z-shape (log prices) and its continuation, on the window's own scale. */
function path(x, e, L, H) {
  const lx = Array.from(x.slice(e - L + 1, e + H + 1), Math.log), w = lx.slice(0, L);
  const mean = w.reduce((a, v) => a + v, 0) / L;
  const sd = Math.sqrt(w.reduce((a, v) => a + (v - mean) ** 2, 0) / L);
  return lx.map((v) => (v - mean) / sd);
}

/** Best first, one window per symbol per gap (overlapping windows are near-copies) and at most 2 per period
 * across symbols (so one market-wide episode can't fill the list). */
function diverse(cands, gap, period) {
  const taken = new Set(), perPeriod = new Map(), picked = [];
  for (const c of cands.sort((a, b) => b.r - a.r)) {
    const own = `${c.symId}|${Math.floor(c.t / gap)}`, p = Math.floor(c.t / period), n = perPeriod.get(p) ?? 0;
    if (taken.has(own) || n >= 2) continue;
    taken.add(own);
    perPeriod.set(p, n + 1);
    if (picked.push(c) === 50) break;
  }
  return picked;
}

/** prices: the query window (L closes). exclude: the query's own {sym, t}. before: replay, only known outcomes. */
async function search(db, { tf, prices, exclude, before }) {
  const started = performance.now(), { L, H, gap, period, known } = TF[tf], meta = await loadMeta(db);
  const z = S.znorm(Array.from(prices, Math.log));
  if (!z) return { error: 'The price never moved in this window.' };
  const p = S.paa(z), q = S.quantize(p), self = exclude && meta.index.get(exclude.sym);

  const rows = await Promise.all([0, 1, 2].map((t) => db.row('lsh', S.bucketKey(tf, p, t, meta.params))));
  const seen = new Set(), cands = [];
  for (const row of rows) {
    for (const e of row ? S.entries(row['f:w']) : []) {
      const id = `${e.symId}|${e.t}`;
      const isQuery = e.symId === self && Math.abs(e.t - exclude.t) < 2 * gap;
      const unknownThen = before !== undefined && e.t + known >= before;
      if (seen.has(id) || isQuery || unknownThen) continue;
      seen.add(id);
      cands.push({ ...e, r: S.qcorr(q, e.q) });
    }
  }
  const picked = diverse(cands, gap, period);

  const matches = await Promise.all(picked.slice(0, 12).map(async (c) => {
    const sym = meta.symbols[c.symId];
    const s = await series(db, tf, tf === '1d' ? sym : `${sym}|${ymd(c.t)}`);
    const e = !s ? -1 : tf === '1d' ? s.d.indexOf(c.t) : (c.t % 1440) - 570;
    if (e < L - 1 || e + H >= s.x.length) return null;
    const pt = path(s.x, e, L, H);
    return { sym, when: label(tf, c.t), r: S.dot(z, pt.slice(0, L)) / L, fwd: s.x[e + H] / s.x[e] - 1, path: pt };
  }));

  const fwd = picked.map((c) => Math.exp(c.fwdBp / 1e4) - 1).sort((a, b) => a - b);
  const forecast = fwd.length === 0 ? null : {
    n: fwd.length,
    up: fwd.filter((r) => r > 0).length / fwd.length,
    median: quantile(fwd, 0.5),
    p10: quantile(fwd, 0.1),
    p90: quantile(fwd, 0.9),
    r: picked.reduce((a, c) => a + c.r, 0) / picked.length,
  };
  return {
    tf, L, H, z: Array.from(z), matches: matches.filter(Boolean).sort((a, b) => b.r - a.r), forecast,
    baseline: meta.params[tf].baseline, windows: meta.params[tf].windows,
    candidates: cands.length, ms: Math.round(performance.now() - started),
  };
}

/** A symbol's latest window (or the one ending at asof) as the query, and what really followed it. */
export async function tickerQuery(db, tf, sym, asof) {
  const { L, H } = TF[tf], meta = await loadMeta(db);
  if (!meta.index.has(sym)) return { error: `Unknown symbol ${sym}.` };
  let s, e, t, sessionStart;
  if (tf === '1d') {
    s = await series(db, '1d', sym);
    e = (s?.x.length ?? 0) - 1;
    while (asof && e >= 0 && s.d[e] > Date.parse(asof) / 864e5) e--;
    t = s?.d[e];
  } else {
    const [day, hhmm] = asof?.split(' ') ?? [];
    const key = day ? day.replaceAll('-', '') : meta.lastSession1m[sym];
    s = key && await series(db, '1m', `${sym}|${key}`);
    e = !s ? -1 : hhmm ? Math.min(s.x.length - 1, hhmm.slice(0, 2) * 60 + +hhmm.slice(3) - 570) : s.x.length - 1;
    sessionStart = (Date.parse(`${key?.slice(0, 4)}-${key?.slice(4, 6)}-${key?.slice(6)}`) / 864e5) * 1440;
    t = sessionStart + 570 + e;
  }
  if (!s || e < L - 1) return { error: `Not enough ${tf === '1d' ? 'daily' : 'minute'} history for ${sym} there.` };

  const before = asof ? (tf === '1d' ? t : sessionStart) : undefined;
  const res = await search(db, { tf, prices: s.x.slice(e - L + 1, e + 1), exclude: { sym, t }, before });
  const known = e + H < s.x.length;
  const anchor = {
    sym,
    when: label(tf, t),
    actual: known ? s.x[e + H] / s.x[e] - 1 : null,
    path: known ? path(s.x, e, L, H) : null,
  };
  return { ...res, anchor };
}
