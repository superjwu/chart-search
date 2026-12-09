import React, { useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import './style.css';

async function api(path) {
  const res = await fetch(path), body = await res.json();
  if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
  return body;
}

const pct = (v, digits = 1) => (v == null ? '-' : `${v >= 0 ? '+' : ''}${(v * 100).toFixed(digits)}%`);
const share = (v, digits = 0) => (v == null ? '-' : `${(v * 100).toFixed(digits)}%`);
const sign = (v) => (v > 0 ? 'up' : v < 0 ? 'down' : '');
function big(n) {
  if (n == null) return '-';
  return n >= 1e6 ? `${(n / 1e6).toFixed(1)}M` : n >= 1e3 ? `${(n / 1e3).toFixed(1)}k` : String(n);
}
const TF = {
  '1d': { button: 'Daily: 40 days → next 20', unit: 'trading days', short: '40 d → 20 d' },
  '1m': { button: 'Intraday: 60 min → next 30', unit: 'minutes', short: '60 min → 30 min' },
};

/** The query (blue) and its analogs (gray; the hovered one orange) on one z-scale, with what followed "now". */
function Chart({ query, matches, L, hl }) {
  const W = 1000, H = 300, n = matches[0]?.path.length ?? query.length;
  const all = [...query, ...matches.flatMap((m) => m.path)].sort((a, b) => a - b);
  const lo = all[Math.floor(all.length * 0.01)], hi = all[Math.ceil(all.length * 0.99) - 1]; // ignore outliers
  const xy = (y, i) => `${((i / (n - 1)) * W).toFixed(1)},${(H - ((y - lo) / (hi - lo)) * H).toFixed(1)}`;
  const d = (ys) => ys.map((y, i) => `${i ? 'L' : 'M'}${xy(y, i)}`).join('');
  const now = ((L - 1) / (n - 1)) * W;
  return (
    <svg className="chart" viewBox={`0 0 ${W} ${H}`}>
      <line x1={now} x2={now} y1="0" y2={H} className="now" />
      {matches.map((m, i) => (
        <path key={i} d={d(m.path)} className={i === hl ? 'hl' : 'analog'}>
          <title>{`${m.sym} ${m.when}  r ${m.r.toFixed(2)}  next ${pct(m.fwd)}`}</title>
        </path>
      ))}
      <path d={d(query)} className="query" />
    </svg>
  );
}

function Results({ res }) {
  const [hl, setHl] = useState(0);
  const { forecast: f, baseline: b, anchor: a, tf, L, H } = res;
  const r = (v) => pct(v, tf === '1m' ? 2 : 1);
  const tiles = [
    [`Analogs that went up over the next ${H} ${TF[tf].unit}`, share(f?.up), `all history ${share(b.upShare)}`],
    ['Median analog return', r(f?.median), `all history ${r(b.median)}`],
    ['p10 to p90 of the analogs', `${r(f?.p10)} … ${r(f?.p90)}`,
      `${f?.n ?? 0} diverse analogs, mean r ${f ? f.r.toFixed(2) : '-'}`],
    ['Searched', big(res.windows), `windows · ${big(res.candidates)} LSH candidates · ${res.ms} ms`],
  ];
  return (
    <>
      <div className="tiles">
        {tiles.map(([title, value, note]) => (
          <div key={title} className="tile"><small>{title}</small><b>{value}</b><span>{note}</span></div>
        ))}
      </div>
      <div className="panel">
        <b>{a.sym}</b>: the {L} {TF[tf].unit} up to {a.when}
        {a.actual != null && (
          <> · what actually happened next: <b className={sign(a.actual)}>{r(a.actual)}</b> (the search only saw
            earlier outcomes)</>
        )}
      </div>
      <div className="panel">
        <h3>The closest historical matches, and what followed</h3>
        {res.matches.length
          ? <Chart query={a.path ?? res.z} matches={res.matches} L={L} hl={hl} />
          : <p>No analogs in this part of shape space.</p>}
        <div className="cards">
          {res.matches.map((m, i) => (
            <div key={i} className={i === hl ? 'card on' : 'card'} onMouseEnter={() => setHl(i)}>
              <b>{m.sym}</b> {m.when}<br />r {m.r.toFixed(2)} · next <b className={sign(m.fwd)}>{r(m.fwd)}</b>
            </div>
          ))}
        </div>
      </div>
    </>
  );
}

const HOURS = ['11:00', '12:00', '13:00', '14:00', '15:00', '']; // ET; '' = the close (the default)

function SearchView({ meta }) {
  const [tf, setTf] = useState('1d'), [sym, setSym] = useState('NVDA');
  const [day, setDay] = useState(''), [time, setTime] = useState(''); // empty day: the latest window
  const [query, setQuery] = useState({ sym: 'NVDA' }); // the page opens on NVDA's latest 40 days
  const [res, setRes] = useState(null), [err, setErr] = useState(null);

  useEffect(() => {
    let current = true; // a slower, older response must not overwrite a newer one
    api(`/api/search?${new URLSearchParams({ tf, ...query })}`)
      .then((v) => current && (setRes(v), setErr(null)), (e) => current && setErr(e.message));
    return () => { current = false; };
  }, [query, tf]);
  const asof = day && (tf === '1m' && time ? `${day} ${time}` : day); // 1m without a time: the session's close
  const submit = (e) => { e.preventDefault(); setQuery(asof ? { sym, asof } : { sym }); };
  const latest = () => { setDay(''); setTime(''); setQuery({ sym }); };

  return (
    <>
      <div className="panel row">
        {Object.entries(TF).map(([k, t]) => (
          <button key={k} className={tf === k ? 'on' : ''} onClick={() => setTf(k)}>{t.button}</button>
        ))}
        <form onSubmit={submit}>
          <input value={sym} onChange={(e) => setSym(e.target.value.toUpperCase())} size={7} list="syms"
            aria-label="Symbol" />
          <datalist id="syms">{meta?.symbols.map((s) => <option key={s} value={s} />)}</datalist>
          <label className="asof">replay as of
            <input type="date" value={day} onChange={(e) => setDay(e.target.value)} aria-label="Replay as of date"
              min={tf === '1d' ? '1962-01-02' : '2016-01-04'} max={new Date().toISOString().slice(0, 10)} />
            {tf === '1m' && ( // trading hours; the 60-minute window needs the first hour, so 11:00 is the earliest
              <select value={time} onChange={(e) => setTime(e.target.value)} aria-label="Replay as of hour">
                {HOURS.map((h) => <option key={h} value={h}>{h || '16:00 close'}</option>)}
              </select>
            )}
          </label>
          <button>Find its déjà vu</button>
          {day && <button type="button" className="ghost" onClick={latest}>Back to latest</button>}
        </form>
        {err && <p className="down">{err}</p>}
      </div>
      {res && <Results res={res} />}
    </>
  );
}

function LiveView() {
  const [data, setData] = useState(null);
  useEffect(() => {
    const load = () => api('/api/live').then(setData, () => {});
    load();
    const id = setInterval(load, 15000);
    return () => clearInterval(id);
  }, []);
  const board = data?.scoreboard ?? {};
  const rate = (s) => (s?.n ? `${share(s.hits / s.n, 1)} of ${big(s.n)}` : '-');
  const rows = (data?.live ?? []).sort((a, b) => a.sym.localeCompare(b.sym));
  return (
    <div className="panel">
      <h3>Live déjà vu (speed layer)</h3>
      <p>Alpaca minute bars → Kafka → Spark Streaming. Each symbol's last 60 minutes is searched every minute and the
        forecast is written to HBase; 30 minutes later the call is scored with atomic HBase counters. Hit rate so far:
        <b> {rate(board.ALL)}</b> calls (a coin flip is 50%), {big(board.ALL?.bars)} bars processed.</p>
      <table>
        <thead>
          <tr>
            <th>Symbol</th><th>Last</th><th>Analogs up</th><th>Median next 30 min</th><th>Best match</th>
            <th>Pattern now</th><th>Hit rate</th><th>Updated (ET)</th>
          </tr>
        </thead>
        <tbody>
          {rows.map((v) => (
            <tr key={v.sym}>
              <td><b>{v.sym}</b></td>
              <td>{v.last.toFixed(2)}</td>
              <td>{share(v.upShare)}</td>
              <td className={sign(v.median)}>{pct(v.median, 2)}</td>
              <td>{v.best ? `${v.best.sym} ${v.best.when} (r ${v.best.r.toFixed(2)})` : '-'}</td>
              <td>{v.patterns.join(', ')}</td>
              <td>{rate(board[v.sym])}</td>
              <td>{v.when}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function PatternRow({ p, base }) {
  const up = p.up / p.n, mean = p.sumBp / p.n / 1e4;
  const ci = 1.96 * Math.sqrt((up * (1 - up)) / p.n), lift = up - base;
  const verdict = Math.abs(lift) <= ci ? 'no edge' : lift > 0 ? 'bullish edge' : 'bearish edge';
  return (
    <tr>
      <td><b>{p.name}</b></td>
      <td>{TF[p.tf].short}</td>
      <td>{big(p.n)}</td>
      <td>{share(up, 1)}</td>
      <td>±{(ci * 100).toFixed(1)} pts</td>
      <td>{share(base, 1)}</td>
      <td className={sign(mean)}>{pct(mean, p.tf === '1d' ? 2 : 3)}</td>
      <td>{verdict}</td>
    </tr>
  );
}

function MythsView({ meta }) {
  const [rows, setRows] = useState([]);
  useEffect(() => { api('/api/patterns').then(setRows, () => {}); }, []);
  const base = Object.fromEntries(rows.filter((p) => p.pattern === 'ALL').map((p) => [p.tf, p.up / p.n]));
  const patterns = rows.filter((p) => p.pattern !== 'ALL')
    .sort((a, b) => a.tf.localeCompare(b.tf) || a.name.localeCompare(b.name));
  return (
    <>
      <div className="panel">
        <h3>Technical analysis on trial</h3>
        <p>Every non-overlapping historical window that matches a textbook pattern (r ≥ 0.85), scored by what happened
          next. A pattern "works" only if its up-rate beats the all-history baseline by more than the 95% confidence
          interval.</p>
        <table>
          <thead>
            <tr>
              <th>Pattern</th><th>Horizon</th><th>Matches</th><th>Went up</th><th>95% CI</th><th>Baseline</th>
              <th>Mean next return</th><th>Verdict</th>
            </tr>
          </thead>
          <tbody>{patterns.map((p) => <PatternRow key={p.tf + p.pattern} p={p} base={base[p.tf]} />)}</tbody>
        </table>
      </div>
      <div className="panel">
        <h3>Can a machine learn the shape? (SparkML)</h3>
        <p>Logistic regression and gradient-boosted trees predict "up over the next H bars" from the 20-point shape plus
          volatility, net move and time of day. They train on the past (daily before 2012, minute before 2024) and are
          scored on the future. An AUC of 0.50 is a coin flip.</p>
        <table>
          <thead>
            <tr>
              <th>Horizon</th><th>Train / test windows</th><th>Test up-rate</th><th>Logistic regression AUC</th>
              <th>Boosted trees AUC</th><th>Trees' top features</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(meta?.ml ?? {}).map(([tf, m]) => (
              <tr key={tf}>
                <td><b>{TF[tf].short}</b></td>
                <td>{big(m.train)} / {big(m.test)}</td>
                <td>{share(m.testUp, 1)}</td>
                <td>{m.logreg.toFixed(3)}</td>
                <td>{m.gbt.toFixed(3)}</td>
                <td>{m.topFeatures.join(', ')}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </>
  );
}

function App() {
  const [meta, setMeta] = useState(null), [tab, setTab] = useState('search');
  useEffect(() => { api('/api/meta').then(setMeta, () => {}); }, []);
  const windows = meta ? meta.params['1d'].windows + meta.params['1m'].windows : null;
  const tabs = [['search', 'Search'], ['live', 'Live'], ['myths', 'Myth-busting']];
  return (
    <main>
      <h1>Chart <span>Search</span></h1>
      <p>Pick a ticker: its last 40 days (or 60 minutes) are matched against {big(windows)} windows of US market history
        ({meta?.symbols.length ?? '-'} symbols) to show what happened after the closest look-alikes.</p>
      <nav>
        {tabs.map(([k, label]) => (
          <button key={k} className={tab === k ? 'on' : ''} onClick={() => setTab(k)}>{label}</button>
        ))}
      </nav>
      {tab === 'search' && <SearchView meta={meta} />}
      {tab === 'live' && <LiveView />}
      {tab === 'myths' && <MythsView meta={meta} />}
      <footer>
        MPCS 53014 final project (jiaxuanwu). Not investment advice. Data: Yahoo Finance (daily), Alpaca (minute).
      </footer>
    </main>
  );
}

createRoot(document.getElementById('root')).render(<App />);
