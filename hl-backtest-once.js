// hl-conditional-backtest.js content in hl-backtest-once.js
// Downloads 100k ticks, tests if calm regime / hour filter raises inside% above BE
import WebSocket from 'ws';

const SYMBOL = '1HZ10V';
const TARGET = Number(process.env.BACKTEST_TICKS || 100000);
const BATCH = 2000;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Best setups from EV scan: dur, offset, insideProfit, outsideLoss, breakeven
const SETUPS = [
  { dur: 7, off: 0.30, inside: 0.20, outside: 0.25, be: 0.556 },
  { dur: 7, off: 0.15, inside: 0.36, outside: 0.17, be: 0.321 },
  { dur: 5, off: 0.25, inside: 0.20, outside: 0.25, be: 0.556 },
  { dur: 5, off: 0.10, inside: 0.40, outside: 0.15, be: 0.273 },
  { dur: 10, off: 0.20, inside: 0.34, outside: 0.18, be: 0.346 },
  { dur: 5, off: 0.15, inside: 0.32, outside: 0.19, be: 0.373 },
];

async function connect() {
  const url = 'wss://api.derivws.com/trading/v1/options/ws/public';
  console.log(`COND TRY CONNECT: ${url}`);
  const ws = new WebSocket(url);
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('connect timeout')), 15000);
    ws.on('open', () => { clearTimeout(timer); resolve(); });
    ws.on('error', (e) => { clearTimeout(timer); reject(e); });
  });
  console.log('COND CONNECTED');
  return ws;
}

async function download() {
  let ws = await connect();
  let reqId = 0;
  const send = (obj) => new Promise((resolve, reject) => {
    const id = ++reqId;
    const timer = setTimeout(() => reject(new Error('timeout')), 30000);
    const handler = (data) => {
      let msg;
      try { msg = JSON.parse(data.toString()); } catch { return; }
      if (msg.req_id !== id) return;
      ws.off('message', handler);
      clearTimeout(timer);
      if (msg.error) reject(new Error(`${msg.error.code}: ${msg.error.message}`));
      else resolve(msg);
    };
    ws.on('message', handler);
    ws.send(JSON.stringify({ ...obj, req_id: id }));
  });

  let all = [];
  let end = 'latest';
  let retries = 0;
  while (all.length < TARGET) {
    try {
      const res = await send({ ticks_history: SYMBOL, adjust_start_time: 1, count: BATCH, end, start: 1, style: 'ticks' });
      const times = res.history?.times || [];
      const prices = res.history?.prices || [];
      if (!times.length) break;
      const batch = times.map((t, i) => ({ time: Number(t), price: Number(prices[i]) }));
      all = batch.concat(all);
      end = batch[0].time - 1;
      retries = 0;
      console.log(`COND DOWNLOAD total ${all.length}/${TARGET} oldest ${new Date(batch[0].time * 1000).toISOString()}`);
      await sleep(7000);
    } catch (e) {
      console.log(`COND DOWNLOAD ERROR at ${all.length}: ${e.message}`);
      if (/RateLimit/i.test(e.message) && retries < 20) {
        retries++;
        console.log(`COND RATE LIMIT retry ${retries}/20 waiting 65s...`);
        await sleep(65000);
        try { ws.close(); } catch {}
        ws = await connect();
        continue;
      }
      if (all.length >= 20000) break;
      throw e;
    }
  }
  try { ws.close(); } catch {}
  const map = new Map();
  for (const t of all) map.set(t.time, t.price);
  return [...map.entries()].sort((a, b) => a[0] - b[0]).map(([time, price]) => ({ time, price }));
}

function rangeOf(ticks, i, n) {
  let hi = -Infinity, lo = Infinity;
  for (let j = i - n + 1; j <= i; j++) {
    const p = ticks[j].price;
    if (p > hi) hi = p;
    if (p < lo) lo = p;
  }
  return hi - lo;
}
function lagosHour(timeSec) {
  return new Date((timeSec + 3600) * 1000).getUTCHours();
}

// Each condition: name, test(ticks, i)
const CONDITIONS = [
  ['ALL', () => true],
  ['range20<=0.30', (t, i) => rangeOf(t, i, 20) <= 0.30],
  ['range20<=0.40', (t, i) => rangeOf(t, i, 20) <= 0.40],
  ['range20<=0.50', (t, i) => rangeOf(t, i, 20) <= 0.50],
  ['range20<=0.60', (t, i) => rangeOf(t, i, 20) <= 0.60],
  ['range20<=0.80', (t, i) => rangeOf(t, i, 20) <= 0.80],
  ['range20>0.80', (t, i) => rangeOf(t, i, 20) > 0.80],
  ['range10<=0.20', (t, i) => rangeOf(t, i, 10) <= 0.20],
  ['range10<=0.30', (t, i) => rangeOf(t, i, 10) <= 0.30],
  ['range10<=0.40', (t, i) => rangeOf(t, i, 10) <= 0.40],
  ['range5<=0.15', (t, i) => rangeOf(t, i, 5) <= 0.15],
  ['range5<=0.20', (t, i) => rangeOf(t, i, 5) <= 0.20],
  ['absMove10<=0.05', (t, i) => Math.abs(t[i].price - t[i - 10].price) <= 0.05],
  ['absMove10<=0.10', (t, i) => Math.abs(t[i].price - t[i - 10].price) <= 0.10],
  ['absMove10<=0.20', (t, i) => Math.abs(t[i].price - t[i - 10].price) <= 0.20],
  ['absMove20<=0.10', (t, i) => Math.abs(t[i].price - t[i - 20].price) <= 0.10],
  ['hour00-05', (t, i) => lagosHour(t[i].time) >= 0 && lagosHour(t[i].time) <= 5],
  ['hour06-09', (t, i) => lagosHour(t[i].time) >= 6 && lagosHour(t[i].time) <= 9],
  ['hour10-13', (t, i) => lagosHour(t[i].time) >= 10 && lagosHour(t[i].time) <= 13],
  ['hour14-17', (t, i) => lagosHour(t[i].time) >= 14 && lagosHour(t[i].time) <= 17],
  ['hour18-23', (t, i) => lagosHour(t[i].time) >= 18 && lagosHour(t[i].time) <= 23],
  ['range20<=0.50+hour14-23', (t, i) => rangeOf(t, i, 20) <= 0.50 && lagosHour(t[i].time) >= 14],
  ['range10<=0.30+absMove10<=0.10', (t, i) => rangeOf(t, i, 10) <= 0.30 && Math.abs(t[i].price - t[i - 10].price) <= 0.10],
];

async function run() {
  console.log('COND START conditional filter backtest');
  const ticks = await download();
  console.log(`COND FINAL ticks ${ticks.length} range ${new Date(ticks[0].time * 1000).toISOString()} to ${new Date(ticks[ticks.length - 1].time * 1000).toISOString()}`);

  const results = [];
  for (const s of SETUPS) {
    for (const [name, test] of CONDITIONS) {
      let wins = 0, total = 0;
      for (let i = 20; i + s.dur < ticks.length; i++) {
        if (!test(ticks, i)) continue;
        total++;
        if (Math.abs(ticks[i + s.dur].price - ticks[i].price) <= s.off) wins++;
      }
      if (!total) continue;
      const rate = wins / total;
      const ev = rate * s.inside - (1 - rate) * s.outside;
      results.push({ ...s, name, wins, total, rate, ev });
      console.log(`COND ${s.dur}t off ±${s.off.toFixed(2)} ${name} inside ${(rate * 100).toFixed(2)}% BE ${(s.be * 100).toFixed(1)}% n=${total} EV $${ev.toFixed(4)}/trade ${ev > 0 ? 'POSITIVE' : ''}`);
    }
  }

  const positive = results.filter((r) => r.ev > 0 && r.total >= 1000).sort((a, b) => b.ev - a.ev);
  console.log('COND POSITIVE FILTERS n>=1000');
  if (!positive.length) console.log('COND VERDICT: NO positive filter found, two-in-one idea dead on 1HZ10V');
  for (const r of positive) {
    console.log(`CONDBEST ${r.dur}t off ±${r.off.toFixed(2)} ${r.name} inside ${(r.rate * 100).toFixed(2)}% BE ${(r.be * 100).toFixed(1)}% n=${r.total} EV $${r.ev.toFixed(4)}/trade EV150 $${(r.ev * 150).toFixed(2)}`);
  }
  const best = [...results].filter((r) => r.total >= 1000).sort((a, b) => b.ev - a.ev).slice(0, 10);
  console.log('COND TOP10 BY EV n>=1000');
  for (const r of best) {
    console.log(`CONDTOP ${r.dur}t off ±${r.off.toFixed(2)} ${r.name} inside ${(r.rate * 100).toFixed(2)}% BE ${(r.be * 100).toFixed(1)}% n=${r.total} EV $${r.ev.toFixed(4)}/trade`);
  }
  console.log('COND DONE copy all COND, CONDBEST, CONDTOP lines');
}

run()
  .catch((e) => console.log(`COND FAIL: ${e.message}`))
  .finally(() => {
    console.log('COND KEEPALIVE: waiting, restore Start Command yarn start to restart bot');
    setInterval(() => {}, 60000);
  });