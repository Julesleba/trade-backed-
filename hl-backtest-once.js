// hl-ev-scanner.js content in hl-backtest-once.js - live payout vs backtest probability
import WebSocket from 'ws';

const SYMBOL = '1HZ10V';
const STAKE = 0.35;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Backtest inside probability from 100,000 ticks
const PROB = {
  '5t': { '0.05': 0.1040, '0.10': 0.1966, '0.15': 0.3053, '0.20': 0.3904, '0.25': 0.4857, '0.30': 0.5599, '0.40': 0.6996, '0.50': 0.8072 },
  '7t': { '0.05': 0.0888, '0.10': 0.1688, '0.15': 0.2624, '0.20': 0.3355, '0.25': 0.4217, '0.30': 0.4881, '0.40': 0.6174, '0.50': 0.7266 },
  '10t': { '0.05': 0.0745, '0.10': 0.1405, '0.15': 0.2185, '0.20': 0.2826, '0.25': 0.3564, '0.30': 0.4142, '0.40': 0.5347, '0.50': 0.6399 },
};
const OFFSETS = [0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.40, 0.50];
const DURATIONS = [5, 7, 10];

async function connect() {
  const url = 'wss://api.derivws.com/trading/v1/options/ws/public';
  console.log(`EVSCAN TRY CONNECT: ${url}`);
  const ws = new WebSocket(url);
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('connect timeout')), 15000);
    ws.on('open', () => { clearTimeout(timer); resolve(); });
    ws.on('error', (e) => { clearTimeout(timer); reject(e); });
  });
  console.log('EVSCAN CONNECTED');
  return ws;
}

async function run() {
  console.log('EVSCAN START live payout vs backtest inside probability');
  const ws = await connect();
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

  async function proposal(type, offset, dur) {
    const barrier = type === 'HIGHER' ? `-${offset.toFixed(2)}` : `+${offset.toFixed(2)}`;
    const res = await send({
      proposal: 1, amount: STAKE, basis: 'stake',
      contract_type: type, currency: 'USD',
      underlying_symbol: SYMBOL, duration: dur, duration_unit: 't',
      barrier,
    });
    const p = res.proposal || {};
    return { payout: Number(p.payout), ask: Number(p.ask_price ?? STAKE), spot: Number(p.spot) };
  }

  const results = [];
  for (const dur of DURATIONS) {
    for (const off of OFFSETS) {
      try {
        const h = await proposal('HIGHER', off, dur);
        await sleep(700);
        const l = await proposal('LOWER', off, dur);
        await sleep(700);
        const insideProfit = Number((h.payout + l.payout - 0.70).toFixed(4));
        const outsideLoss = Number((0.70 - Math.min(h.payout, l.payout)).toFixed(4));
        const denom = insideProfit + outsideLoss;
        const breakeven = denom > 0 ? outsideLoss / denom : 1;
        const prob = PROB[`${dur}t`][off.toFixed(2)];
        const ev = prob * insideProfit - (1 - prob) * outsideLoss;
        const row = { dur, off, payH: h.payout, payL: l.payout, insideProfit, outsideLoss, breakeven, prob, ev };
        results.push(row);
        console.log(`EVSCAN ${dur}t off ±${off.toFixed(2)} payH $${h.payout} payL $${l.payout} in +$${insideProfit} out -$${outsideLoss} BE ${(breakeven * 100).toFixed(1)}% trueInside ${(prob * 100).toFixed(2)}% EV $${ev.toFixed(4)}/trade EV150 $${(ev * 150).toFixed(2)}`);
      } catch (e) {
        console.log(`EVSCAN SKIP ${dur}t off ±${off.toFixed(2)}: ${e.message}`);
        await sleep(3000);
      }
    }
  }
  ws.close();

  results.sort((a, b) => b.ev - a.ev);
  console.log('EVSCAN BEST TO WORST');
  for (const r of results) {
    console.log(`EVBEST ${r.dur}t off ±${r.off.toFixed(2)} EV $${r.ev.toFixed(4)}/trade EV150 $${(r.ev * 150).toFixed(2)} BE ${(r.breakeven * 100).toFixed(1)}% true ${(r.prob * 100).toFixed(2)}% in +$${r.insideProfit} out -$${r.outsideLoss}`);
  }
  if (results.length && results[0].ev > 0) console.log(`EVSCAN VERDICT: POSITIVE setup exists ${results[0].dur}t ±${results[0].off.toFixed(2)} EV $${results[0].ev.toFixed(4)}/trade`);
  else console.log('EVSCAN VERDICT: ALL setups negative EV at current payout, two-in-one is priced trap unless regime filter raises inside%');
  console.log('EVSCAN DONE copy all EVSCAN and EVBEST lines');
}

run()
  .catch((e) => console.log(`EVSCAN FAIL: ${e.message}`))
  .finally(() => {
    console.log('EVSCAN KEEPALIVE: waiting, restore Start Command yarn start to restart bot');
    setInterval(() => {}, 60000);
  });