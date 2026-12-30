// hl-backtest-once.js - standalone backtest, does not trade, does not touch deriv.js
import WebSocket from 'ws';

const SYMBOL = '1HZ10V';
const TARGET = Number(process.env.BACKTEST_TICKS || 100000);
const BATCH = 5000;
const WS_URL = 'wss://ws.derivws.com/websockets/v3?app_id=1089';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function runBacktest() {
  console.log(`BACKTEST START: downloading ${TARGET} ticks ${SYMBOL}`);
  const ws = new WebSocket(WS_URL);
  await new Promise((resolve, reject) => { ws.on('open', resolve); ws.on('error', reject); });
  console.log('BACKTEST CONNECTED');

  let reqId = 0;
  const send = (obj) => new Promise((resolve, reject) => {
    const id = ++reqId;
    const timer = setTimeout(() => reject(new Error('timeout')), 30000);
    const handler = (data) => {
      const msg = JSON.parse(data.toString());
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
  while (all.length < TARGET) {
    const res = await send({ ticks_history: SYMBOL, adjust_start_time: 1, count: BATCH, end, start: 1, style: 'ticks' });
    const times = res.history?.times || [];
    const prices = res.history?.prices || [];
    if (!times.length) break;
    const batch = times.map((t, i) => ({ time: Number(t), price: Number(prices[i]) }));
    all = batch.concat(all);
    end = batch[0].time - 1;
    console.log(`BACKTEST DOWNLOAD total ${all.length} oldest ${new Date(batch[0].time * 1000).toISOString()}`);
    await sleep(500);
  }
  ws.close();

  const map = new Map();
  for (const t of all) map.set(t.time, t.price);
  const ticks = [...map.entries()].sort((a, b) => a[0] - b[0]).map(([time, price]) => ({ time, price }));
  console.log(`BACKTEST FINAL ticks ${ticks.length} range ${new Date(ticks[0].time * 1000).toISOString()} to ${new Date(ticks[ticks.length - 1].time * 1000).toISOString()}`);

  const offsets = [0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.40, 0.50];
  const durations = [5, 7, 10];

  console.log('BACKTEST HL SIMULATION every tick entry payout win +0.40 loss -0.15 BE 27.3%');
  for (const dur of durations) {
    for (const off of offsets) {
      let wins = 0, total = 0;
      for (let i = 0; i + dur < ticks.length; i++) {
        total++;
        if (Math.abs(ticks[i + dur].price - ticks[i].price) <= off) wins++;
      }
      const rate = wins / total * 100;
      const pnl150 = wins / total * 150 * 0.40 - (1 - wins / total) * 150 * 0.15;
      console.log(`BACKTEST ${dur}t offset ±${off.toFixed(2)} inside ${rate.toFixed(2)}% wins ${wins}/${total} PnLper150 $${pnl150.toFixed(2)}`);
    }
  }

  console.log('BACKTEST BOT TIMING entry every 29 ticks');
  for (const dur of durations) {
    for (const off of offsets) {
      let wins = 0, total = 0;
      for (let i = 0; i + dur < ticks.length; i += 29) {
        total++;
        if (Math.abs(ticks[i + dur].price - ticks[i].price) <= off) wins++;
      }
      console.log(`BACKTEST29 ${dur}t offset ±${off.toFixed(2)} inside ${(wins / total * 100).toFixed(2)}% W:${wins} L:${total - wins} PnL $${(wins * 0.40 - (total - wins) * 0.15).toFixed(2)}`);
    }
  }
  console.log('BACKTEST DONE copy all BACKTEST lines, then restore Start Command');
}

runBacktest()
  .catch((e) => console.log(`BACKTEST FAIL: ${e.message}`))
  .finally(() => {
    console.log('BACKTEST KEEPALIVE: waiting, restore Start Command to restart bot');
    setInterval(() => {}, 60000);
  });