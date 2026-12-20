// losingnotaoption backend: zero dependencies, needs Node 22+. Run: node server.js
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import zlib from 'node:zlib';
const PORT = process.env.PORT || 3000, CB = 'https://api.exchange.coinbase.com/products/BTC-USD';
const j = async (u) => { const r = await fetch(u, { headers: { 'User-Agent': 'losingnotaoption' }, signal: AbortSignal.timeout(5000) }); if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); };
const S = { events: [], px: {}, samples: [], comp: null, trades: [], seen: new Set(), c1: [], c5: [], book: null, kalshi: null, poly: null, signal: null, zones: {}, log: [], marks: [], lastSide: 'WAIT', errors: {}, updated: 0 };
const E0 = { supply: [], demand: [] }, WIN = 900, now = () => Date.now() / 1000;
const cdf = (z) => { const t = 1 / (1 + 0.2316419 * Math.abs(z)), d = 0.3989423 * Math.exp(-z * z / 2); const p = d * t * (0.3193815 + t * (-0.3565638 + t * (1.781478 + t * (-1.821256 + t * 1.330274)))); return z > 0 ? 1 - p : p; };
const mapC = (a) => a.map(([t, l, h, o, c, v]) => ({ time: t, low: l, high: h, open: o, close: c, volume: v })).reverse();

// ---- live trades: Coinbase WebSocket (public "matches" channel); REST polling only as a backup ----
let wsBeat = 0, wsBackoff = 1000;
function addTrade(t) { if (S.seen.has(t.id)) return; S.seen.add(t.id); S.trades.push(t); }
function onWsMessage(raw) {
  const m = JSON.parse(raw);
  if (m.type === 'match' || m.type === 'last_match') { addTrade({ id: m.trade_id, time: Date.parse(m.time) / 1000, price: +m.price, size: +m.size, takerBuy: m.side === 'sell' }); wsBeat = now(); S.errors.ws = null; } // Coinbase 'side' = maker side
  else if (m.type === 'heartbeat') { wsBeat = now(); S.errors.ws = null; }
  else if (m.type === 'error') S.errors.ws = m.reason || m.message || 'websocket error';
}
function connectTrades() {
  let ws;
  try { ws = new WebSocket('wss://ws-feed.exchange.coinbase.com'); } catch (e) { S.errors.ws = e.message; return setTimeout(connectTrades, 5000); }
  ws.onopen = () => { wsBackoff = 1000; ws.send(JSON.stringify({ type: 'subscribe', product_ids: ['BTC-USD'], channels: ['matches', 'heartbeat'] })); };
  ws.onmessage = (ev) => { try { onWsMessage(ev.data); } catch {} };
  ws.onerror = () => { S.errors.ws = 'live feed error, using backup polling'; };
  ws.onclose = () => { setTimeout(connectTrades, wsBackoff); wsBackoff = Math.min(wsBackoff * 2, 30000); };
}
async function pollTrades() { // backup path: only runs while the WebSocket is silent
  if (now() - wsBeat < 10) return;
  try {
    for (const t of (await j(CB + '/trades?limit=100')).reverse()) addTrade({ id: t.trade_id, time: Date.parse(t.time) / 1000, price: +t.price, size: +t.size, takerBuy: t.side === 'sell' });
    S.errors.trades = null;
  } catch (e) { S.errors.trades = e.message; }
}
setInterval(() => { const cut = now() - 3600; S.trades = S.trades.filter((t) => t.time > cut); if (S.seen.size > 40000) S.seen = new Set(S.trades.map((t) => t.id)); }, 10000);
function candles15s() {
  const m = new Map();
  for (const t of S.trades) { const k = Math.floor(t.time / 15) * 15, c = m.get(k);
    if (!c) m.set(k, { time: k, open: t.price, high: t.price, low: t.price, close: t.price, volume: t.size });
    else { c.high = Math.max(c.high, t.price); c.low = Math.min(c.low, t.price); c.close = t.price; c.volume += t.size; } }
  return [...m.values()].sort((a, b) => a.time - b.time);
}
function findZones(c, n = 3) { // swing highs/lows -> supply/demand zones
  const sup = [], dem = [], price = c.length ? c[c.length - 1].close : 0;
  for (let i = n; i < c.length - n; i++) {
    const s = c.slice(i - n, i + n + 1), x = c[i];
    if (s.every((k) => k.high <= x.high)) sup.push({ top: x.high, bottom: Math.max(x.open, x.close), time: x.time });
    if (s.every((k) => k.low >= x.low)) dem.push({ top: Math.min(x.open, x.close), bottom: x.low, time: x.time });
  }
  const near = (a, up) => a.filter((z) => (up ? z.bottom > price : z.top < price)).sort((p, q) => Math.abs(p.bottom - price) - Math.abs(q.bottom - price)).slice(0, 3);
  return { supply: near(sup, true), demand: near(dem, false) };
}
async function pollSlow() {
  try { const [a, b, bk] = await Promise.all([j(CB + '/candles?granularity=60'), j(CB + '/candles?granularity=300'), j(CB + '/book?level=2')]);
    S.c1 = mapC(a); S.c5 = mapC(b); S.zones = { c5: findZones(S.c5, 3), c1: findZones(S.c1, 3) }; S.book = bk; S.errors.coinbase = null;
  } catch (e) { S.errors.coinbase = e.message; }
  try { const d = await j('https://api.elections.kalshi.com/trade-api/v2/markets?series_ticker=KXBTC15M&status=open&limit=10');
    const m = (d.markets || []).sort((p, q) => p.close_time.localeCompare(q.close_time))[0];
    S.kalshi = m ? { ticker: m.ticker, strike: +m.floor_strike || null, close: Date.parse(m.close_time) / 1000, yesBid: +m.yes_bid_dollars, yesAsk: +m.yes_ask_dollars, noBid: +m.no_bid_dollars, noAsk: +m.no_ask_dollars } : null; S.errors.kalshi = null;
  } catch (e) { S.errors.kalshi = e.message; S.kalshi = null; }
  try { const start = Math.floor(now() / WIN) * WIN, ev = await j('https://gamma-api.polymarket.com/events?slug=btc-updown-15m-' + start);
    const mk = ev[0] && ev[0].markets && ev[0].markets[0];
    if (mk) { const o = JSON.parse(mk.outcomes), p = JSON.parse(mk.outcomePrices); S.poly = { slug: 'btc-updown-15m-' + start, up: +p[o.indexOf('Up')], down: +p[o.indexOf('Down')] }; } else S.poly = null;
    S.errors.poly = null;
  } catch (e) { S.errors.poly = e.message; S.poly = null; }
  S.updated = now();
}
// ---- multi-exchange composite price (median of exchanges that feed Kalshi's settlement index) ----
async function pollTickers() {
  const get = async (k, f) => { try { S.px[k] = { price: await f(), t: now() }; S.errors['px_' + k] = null; } catch (e) { S.errors['px_' + k] = e.message; } };
  await Promise.all([
    get('Coinbase', async () => +(await j(CB + '/ticker')).price),
    get('Kraken', async () => +Object.values((await j('https://api.kraken.com/0/public/Ticker?pair=XBTUSD')).result)[0].c[0]),
    get('Bitstamp', async () => +(await j('https://www.bitstamp.net/api/v2/ticker/btcusd/')).last),
    get('Gemini', async () => +(await j('https://api.gemini.com/v1/pubticker/btcusd')).last),
  ]);
  const t = now(), v = Object.values(S.px).filter((x) => t - x.t < 10 && x.price > 0).map((x) => x.price).sort((a, b) => a - b);
  if (!v.length) return;
  const m = v.length % 2 ? v[(v.length - 1) / 2] : (v[v.length / 2 - 1] + v[v.length / 2]) / 2;
  S.comp = { price: m, n: v.length, t }; S.samples.push({ time: Math.floor(t), price: m }); if (S.samples.length > 10800) S.samples.shift();
}
function chartCandles(sec) { // candles from composite samples; 1m/5m history before the first sample comes from Coinbase
  const m = new Map();
  for (const p of S.samples) { const k = Math.floor(p.time / sec) * sec, c = m.get(k);
    if (!c) m.set(k, { time: k, open: p.price, high: p.price, low: p.price, close: p.price, volume: 0 });
    else { c.high = Math.max(c.high, p.price); c.low = Math.min(c.low, p.price); c.close = p.price; } }
  const live = [...m.values()].sort((a, b) => a.time - b.time);
  if (sec === 15) return live;
  const first = S.samples.length ? Math.ceil(S.samples[0].time / sec) * sec : Infinity;
  return (sec === 60 ? S.c1 : S.c5).filter((c) => c.time < first).concat(live.filter((c) => c.time >= first));
}
// ---- economic calendar: this week's high-impact US events (Forex Factory public feed) ----
async function pollEvents() {
  try {
    const d = await j('https://nfs.faireconomy.media/ff_calendar_thisweek.json');
    if (!Array.isArray(d)) throw new Error('unexpected calendar format');
    S.events = d.filter((e) => e.country === 'USD' && String(e.impact).toLowerCase() === 'high' && !isNaN(Date.parse(e.date)))
      .map((e) => ({ title: e.title, time: Date.parse(e.date) / 1000, forecast: e.forecast || null, previous: e.previous || null })).sort((a, b) => a.time - b.time);
    S.errors.events = null;
  } catch (e) { S.errors.events = e.message; }
}
// ---- market character: Kaufman efficiency ratio (net move / total path). ~0.2 is a random walk at 15 bars ----
const eff = (c, n) => { const a = c.slice(-(n + 1)).map((x) => x.close); if (a.length < n + 1) return null; let p = 0; for (let i = 1; i < a.length; i++) p += Math.abs(a[i] - a[i - 1]); return p ? Math.abs(a[a.length - 1] - a[0]) / p : 0; };
// ---- TradingView-style indicators ----
const ema = (a, n) => { const k = 2 / (n + 1); let e = a[0]; for (let i = 1; i < a.length; i++) e = a[i] * k + e * (1 - k); return e; };
const trend = (c) => (c.length >= 22 ? Math.sign(ema(c.map((x) => x.close), 9) - ema(c.map((x) => x.close), 21)) : null);
const rsi = (a, n = 14) => { if (a.length <= n) return null; let g = 0, l = 0;
  for (let i = 1; i <= n; i++) { const d = a[i] - a[i - 1]; if (d > 0) g += d; else l -= d; } g /= n; l /= n;
  for (let i = n + 1; i < a.length; i++) { const d = a[i] - a[i - 1]; g = (g * (n - 1) + Math.max(d, 0)) / n; l = (l * (n - 1) + Math.max(-d, 0)) / n; }
  return l === 0 ? 100 : 100 - 100 / (1 + g / l); }; // Wilder RSI, same method TradingView uses
function computeSignal() { // runs every second
  const last = S.trades[S.trades.length - 1]; if (!last || S.c1.length < 30) return;
  const t = now(), price = S.comp && t - S.comp.t < 10 ? S.comp.price : last.price, start = Math.floor(t / WIN) * WIN, left = start + WIN - t;
  const openC = S.c1.find((c) => c.time === start), open = (S.kalshi && S.kalshi.strike) || (openC && openC.open) || null; if (!open) return;
  const rets = S.c1.slice(-30).map((c, i, a) => i ? Math.log(c.close / a[i - 1].close) : 0).slice(1);
  const rms = (a) => Math.sqrt(a.reduce((s, x) => s + x * x, 0) / a.length), sd = Math.max(rms(rets), rms(rets.slice(-10))) * price || 1; // $ per sqrt(min)
  const z = (price - open) / (sd * Math.sqrt(Math.max(left, 0) / 60 + 0.5));
  const rec = S.trades.filter((x) => x.time > t - 60), bv = rec.filter((x) => x.takerBuy).reduce((s, x) => s + x.size, 0), sv = rec.reduce((s, x) => s + x.size, 0) - bv;
  const flow = bv + sv > 0 ? (bv - sv) / (bv + sv) : 0;
  let imb = 0, bidV = 0, askV = 0, bidU = 0, askU = 0;
  if (S.book) { const lim = price * 0.005; bidV = S.book.bids.filter((b) => +b[0] > price - lim).reduce((s, b) => s + +b[1], 0); askV = S.book.asks.filter((a) => +a[0] < price + lim).reduce((s, a) => s + +a[1], 0); imb = bidV + askV ? (bidV - askV) / (bidV + askV) : 0; bidU = S.book.bids.filter((b) => +b[0] > price - lim).reduce((s, b) => s + b[0] * b[1], 0); askU = S.book.asks.filter((a) => +a[0] < price + lim).reduce((s, a) => s + a[0] * a[1], 0); }
  const old = S.samples.find((x) => x.time > t - 60), mom = old ? Math.max(-1, Math.min(1, (price - old.price) / (sd || 1))) : 0;
  const pUp = Math.min(0.97, Math.max(0.03, 1 / (1 + Math.exp(-1.5 * z)) + 0.025 * flow + 0.015 * imb + 0.01 * mom)), conf = Math.round(Math.abs(pUp - 0.5) * 200);
  let side = pUp > 0.6 ? 'LONG' : pUp < 0.4 ? 'SHORT' : 'WAIT'; if (left < 45) side = 'WAIT';
  const mkt = S.kalshi ? (S.kalshi.yesBid + S.kalshi.yesAsk) / 2 : null;
  // Suggested-position logic: BUY to enter, HOLD while it works, SELL to take profit / on reversal / near the end
  const kb = S.kalshi, c100 = (x) => Math.round(x * 100), nm = (d) => (d === 'LONG' ? 'UP' : 'DOWN');
  const bu = rec.filter((x) => x.takerBuy).reduce((a, x) => a + x.size * x.price, 0), su = rec.filter((x) => !x.takerBuy).reduce((a, x) => a + x.size * x.price, 0);
  const mark = (kind, d) => S.marks.push({ time: Math.floor(t), kind, dir: d, price, conf, grade: conf > 70 ? 'A' : 'B' });
  if (S.pos && S.pos.start !== start) S.pos = null;
  let action = 'WAIT', dir = null, note = '';
  const m1 = chartCandles(60).slice(-100), m15 = chartCandles(15).slice(-100), want = side === 'LONG' ? 1 : -1;
  const t1 = trend(m1), t15 = trend(m15), rs = rsi(m1.map((x) => x.close)), rsOk = rs == null || (side === 'LONG' ? rs < 75 : rs > 25);
  const score = [t1 === null || t1 === want, t15 === null || t15 === want, rsOk].filter(Boolean).length, confl = side !== 'WAIT' && score >= 2;
  const cand = side !== 'WAIT' && conf > 45 && confl ? side : null; S.eCnt = cand && S.eCnt && S.eCnt.side === cand ? { side: cand, n: S.eCnt.n + 1 } : { side: cand, n: cand ? 1 : 0 };
  if (S.pos) {
    const isL = S.pos.side === 'LONG', val = kb ? (isL ? kb.yesBid : kb.noBid) : null, pHeld = isL ? pUp : 1 - pUp;
    S.rv = pHeld < 0.45 ? (S.rv || 0) + 1 : 0;
    let why = null;
    if (left < 45) why = 'Window is about to close';
    else if (val != null && S.pos.entry != null && val - S.pos.entry >= 0.08) why = 'Take profit, contract is up ' + c100(val - S.pos.entry) + '¢';
    else if (S.rv >= 3) why = 'Model now favors the other side';
    if (why) { S.sellAt = { t, dir: S.pos.side, note: why }; mark('SELL', S.pos.side); S.pos = null; S.rv = 0; }
    else { action = t - S.pos.t < 30 ? 'BUY' : 'HOLD'; dir = S.pos.side;
      note = (action === 'BUY' ? 'Grade ' + S.pos.grade + ' call, ' + S.pos.conf + '% confidence. ' : '') + (S.pos.entry != null && val != null ? 'Entry ' + c100(S.pos.entry) + '¢, now ' + c100(val) + '¢ (' + (val >= S.pos.entry ? '+' : '') + c100(val - S.pos.entry) + '¢)' : 'Model sees ' + nm(dir)); }
  }
  if (!S.pos && action === 'WAIT') {
    if (S.sellAt && t - S.sellAt.t < 30) { action = 'SELL'; dir = S.sellAt.dir; note = 'Close your ' + nm(dir) + ' position. ' + S.sellAt.note; }
    else if (S.eCnt.n >= 3) { S.pos = { side, start, t, grade: conf > 70 ? 'A' : 'B', conf, entry: kb ? (side === 'LONG' ? kb.yesAsk : kb.noAsk) : null }; action = 'BUY'; dir = side; S.rv = 0; mark('BUY', side); if (!S.log.find((x) => x.start === start)) S.log.push({ start, side, conf, grade: S.pos.grade, open, entry: price });
      note = 'Grade ' + S.pos.grade + ' call, ' + conf + '% confidence. Model sees ' + nm(side) + (S.pos.entry != null ? '. Entry about ' + c100(S.pos.entry) + '¢' : ''); }
  }
  if (action === 'WAIT') note = left < 45 ? 'Too close to the window end for a new entry' : side !== 'WAIT' && conf > 45 && !confl ? 'Chart checks disagree (' + score + ' of 3), no call' : S.eCnt.n > 0 ? 'Confirming ' + nm(side) + ' signal...' : side !== 'WAIT' ? 'Leaning ' + nm(side) + ' but only ' + conf + '% confidence (needs over 45%)' : 'No clear edge right now';
  S.marks = S.marks.slice(-150);
  S.signal = { side, action, dir, note, pUp, conf, price, open, left, flow, imb, bidV, askV, buyVol: bv, sellVol: sv, buyUsd: bu, sellUsd: su, bidUsd: bidU, askUsd: askU, mom, er: eff(m1, 15), chart: { t1, t15, rsi: rs, score }, flip: Math.min(1, 2 * (1 - cdf(Math.abs(z)))), mktUp: mkt, edge: mkt != null ? pUp - mkt : null, t };
  
  const w = S.log.find((x) => x.start === start); 
  for (const x of S.log) if (!x.result && t > x.start + WIN && S.c1.length) { const e = S.c1.find((c) => c.time === x.start + WIN - 60); if (e) { x.close = e.close; x.result = (e.close >= x.open ? 'LONG' : 'SHORT') === x.side ? 'WIN' : 'LOSS'; } }
  S.log = S.log.slice(-50);
}
const guard = (fn) => { let b = false; return async () => { if (b) return; b = true; try { await fn(); } finally { b = false; } }; };
setInterval(guard(pollEvents), 30 * 60 * 1000); pollEvents(); setInterval(guard(pollTickers), 1000); setInterval(guard(pollTrades), 1000); setInterval(guard(pollSlow), 2000); setInterval(computeSignal, 1000);
pollTickers(); pollTrades().then(pollSlow).then(computeSignal);
function buildState(full) {
  const cut = (a) => (full ? a : a.slice(-3)), A15 = chartCandles(15), A1 = chartCandles(60), A5 = chartCandles(300);
  return { now: now(), c15: cut(A15), c1: cut(A1), c5: cut(A5), px: S.px, events: S.events, zones: { c15: findZones(A15, 2), c1: findZones(A1, 3), c5: findZones(A5, 3) }, kalshi: S.kalshi, poly: S.poly, signal: S.signal, marks: S.marks, log: S.log, errors: S.errors };
}
const HEAD = { 'X-Content-Type-Options': 'nosniff', 'Referrer-Policy': 'no-referrer' };
function send(q, r, type, body) { // gzip when the browser accepts it
  const buf = Buffer.from(body), gz = buf.length > 1024 && /\bgzip\b/.test(q.headers['accept-encoding'] || '');
  r.writeHead(200, { ...HEAD, 'Content-Type': type, 'Cache-Control': 'no-cache', ...(gz ? { 'Content-Encoding': 'gzip', Vary: 'Accept-Encoding' } : {}) });
  r.end(gz ? zlib.gzipSync(buf) : buf);
}
const clients = new Set(); // live browser connections (Server-Sent Events): the server pushes, the browser never polls
setInterval(() => {
  if (!clients.size) return;
  const t = now(), light = JSON.stringify({ full: false, d: buildState(false) });
  let full = null;
  for (const c of clients) {
    let msg = light;
    if (t - c.fullAt >= 30) { full = full || JSON.stringify({ full: true, d: buildState(true) }); msg = full; c.fullAt = t; }
    try { c.res.write('data: ' + msg + '\n\n'); } catch { clients.delete(c); }
  }
}, 1000);
http.createServer((q, r) => {
  const u = new URL(q.url, 'http://x');
  if (u.pathname === '/api/stream') {
    r.writeHead(200, { ...HEAD, 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache, no-transform', Connection: 'keep-alive', 'X-Accel-Buffering': 'no' });
    r.write('retry: 2000\n\ndata: ' + JSON.stringify({ full: true, d: buildState(true) }) + '\n\n');
    const c = { res: r, fullAt: now() }; clients.add(c); q.on('close', () => clients.delete(c)); return;
  }
  if (u.pathname === '/api/state') return send(q, r, 'application/json', JSON.stringify(buildState(u.searchParams.get('full') === '1')));
  if (u.pathname === '/healthz') return send(q, r, 'text/plain', 'ok');
  if (u.pathname !== '/' && u.pathname !== '/index.html') { r.writeHead(404, HEAD); return r.end('Not found'); }
  send(q, r, 'text/html; charset=utf-8', fs.readFileSync(path.join(import.meta.dirname, 'index.html')));
}).listen(PORT, () => console.log('losingnotaoption running on port ' + PORT));
process.on('SIGTERM', () => process.exit(0));
connectTrades();
