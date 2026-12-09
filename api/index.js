// The API Lambda: CloudFront -> API Gateway -> here -> HBase REST on the EMR primary (inside the VPC).
import { timingSafeEqual } from 'node:crypto';
import { loadMeta, tickerQuery } from './search.js';

const b64 = (s) => Buffer.from(s, 'base64');
const long = (b) => Number(b.readBigInt64BE()); // #b counters are 8-byte big-endian longs

/** HBase REST: "row" reads one row, "prefix*" every row with that prefix. -> [{key, cells: {"f:col": Buffer}}] */
async function hbase(table, row) {
  const url = `${process.env.HBASE_REST_URL}/jiaxuanwu_shazam_${table}/${encodeURIComponent(row)}`;
  const res = await fetch(url, { headers: { accept: 'application/json' }, signal: AbortSignal.timeout(10000) });
  if (res.status === 404) return [];
  if (!res.ok) throw new Error(`HBase REST ${res.status}`);
  return (await res.json()).Row.map((r) => ({
    key: b64(r.key).toString(),
    cells: Object.fromEntries(r.Cell.map((c) => [b64(c.column).toString(), b64(c.$)])),
  }));
}

const row = async (table, key) => (await hbase(table, key))[0]?.cells ?? null;

// A warm Lambda container keeps meta and series rows for 10 minutes (LSH rows are too big to keep).
const cache = new Map();
async function cached(table, key) {
  const id = `${table}/${key}`, hit = cache.get(id);
  if (hit && Date.now() - hit.at < 6e5) return hit.value;
  if (cache.size > 5000) cache.clear();
  const value = await row(table, key);
  cache.set(id, { value, at: Date.now() });
  return value;
}
const db = { row, cached };

const ASOF = /^\d{4}-\d{2}-\d{2}( \d{2}:\d{2})?$/;
const SYM = /^[A-Z0-9.^]{1,10}$/;

const routes = {
  async search({ tf, sym = '', asof }) {
    if (tf !== '1d' && tf !== '1m') return [400, { error: 'tf must be 1d or 1m.' }];
    if (asof && !ASOF.test(asof)) return [400, { error: 'asof looks like 2024-06-03 (1m: 2024-06-03 10:45).' }];
    const s = sym.toUpperCase();
    const res = SYM.test(s) ? await tickerQuery(db, tf, s, asof) : { error: 'Send a sym, like AAPL or ^GSPC.' };
    return [res.error ? 400 : 200, res];
  },

  async meta() {
    const { index, params: { planes, ...params }, ...meta } = await loadMeta(db);
    return [200, { ...meta, params }];
  },

  async patterns() {
    const rows = await hbase('patterns', 'P|*');
    return [200, rows.map(({ cells: c }) => ({
      ...JSON.parse(c['f:json']), n: long(c['f:n']), up: long(c['f:up']), sumBp: long(c['f:sum_bp']),
    }))];
  },

  async live() {
    const [live, board] = await Promise.all([hbase('live', 'L_*'), hbase('scoreboard', 'S_*')]);
    const counters = (cells) => Object.fromEntries(Object.entries(cells).map(([c, b]) => [c.slice(2), long(b)]));
    return [200, {
      live: live.filter((r) => r.cells['f:json']).map((r) => JSON.parse(r.cells['f:json'])),
      scoreboard: Object.fromEntries(board.map((r) => [r.key.slice(2), counters(r.cells)])),
    }];
  },
};

// CloudFront adds a secret header to every origin request; a request straight to API Gateway lacks it.
const secret = Buffer.from(process.env.ORIGIN_VERIFY_SECRET ?? '');
function fromCloudFront(header = '') {
  const value = Buffer.from(header);
  return secret.length > 0 && value.length === secret.length && timingSafeEqual(value, secret);
}

export async function handler(event) {
  const name = event.rawPath.replace('/api/', '');
  let [status, body] = [404, { error: 'No such route.' }];
  if (!fromCloudFront(event.headers?.['x-origin-verify'])) {
    [status, body] = [403, { error: 'Forbidden' }];
  } else if (Object.hasOwn(routes, name)) {
    try {
      [status, body] = await routes[name](event.queryStringParameters ?? {});
    } catch (e) {
      console.error(e);
      [status, body] = [502, { error: 'The serving layer is unavailable, try again shortly.' }];
    }
  }
  const headers = { 'content-type': 'application/json', 'cache-control': 'no-store' };
  return { statusCode: status, headers, body: JSON.stringify(body) };
}
