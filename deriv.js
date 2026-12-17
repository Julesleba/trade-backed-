// deriv.js - V14.6 DERIV ONLY - NO LOGIC CHANGE - Moved as-is from V14.6
import WebSocket from 'ws';

// ---- Deps injected from index.js (so no logic changes) ----
let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { deps?.addDerivLog(m); }

// ---- Deriv Defaults - EXACT from V14.6 ----
export const DERIV_DEFAULTS = {
  SYMBOL: 'R_100',
  STAKE: Number(process.env.DERIV_STAKE || 0.35),
  STREAK: 3,
  EMA_PERIOD: 20,
  MIN_MOVE: 0.5,
  POST_TRADE_WAIT_MS: 15000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: 1.80,
  DAILY_PROFIT: 1.00,
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};

export const DERIV_TOKEN = process.env.DERIV_TOKEN || '';
export const DERIV_MODE = (process.env.DERIV_MODE || 'demo').toLowerCase();
export const DERIV_APP_ID = process.env.DERIV_APP_ID || '';
export const DERIV_ACCOUNT_ID = process.env.DERIV_ACCOUNT_ID || '';
export const DERIV_REST_BASE = (process.env.DERIV_REST_BASE || 'https://api.derivws.com').replace(/\/+$/, '');
export const DERIV_PUBLIC_WS_URL = 'wss://api.derivws.com/trading/v1/options/ws/public';

// ---- Deriv State - EXACT from V14.6 ----
export let deriv = {
  isRunning: true,
  enabled: !!DERIV_TOKEN,
  connected: false,
  loginid: null,
  balance: 0,
  currency: 'USD',
  lastPrice: null,
  priceHistory: [],
  referencePrice: null,
  ema20: null,
  inTrade: false,
  currentContractId: null,
  currentType: null,
  currentStake: DERIV_DEFAULTS.STAKE,
  tradesToday: 0,
  winsToday: 0,
  lossesToday: 0,
  consecutiveLosses: 0,
  dailyPnl: 0,
  currentDate: '',
  cooldownUntil: null,
  lastResult: null,
  lastTickAt: null,
  lastSignal: null,
  lastPollAt: null,
  lastPollError: null,
  pollCount: 0,
  dailyStoppedReason: null,
};

export function setDerivState(next) { deriv = { ...deriv, ...next }; }
export function getDerivState() { return deriv; }

// V14.5: EMA REMOVED - kept as stub
export function calcDerivEMA20(prices, prevEma) { return null; }

export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) {
    try {
      const y = await deps.getDerivDailyReport(deriv.currentDate);
      log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`);
    } catch (e) {}
  }
  deriv.currentDate = newDateStr;
  deriv.tradesToday = 0;
  deriv.winsToday = 0;
  deriv.lossesToday = 0;
  deriv.consecutiveLosses = 0;
  deriv.dailyPnl = 0;
  deriv.cooldownUntil = null;
  deriv.referencePrice = null;
  deriv.priceHistory = [];
  deriv.ema20 = null;
  deriv.dailyStoppedReason = null;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Daily Profit: +$${DERIV_DEFAULTS.DAILY_PROFIT} Daily Loss Limit: -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}

// ---- WS - EXACT from V14.6 ----
let derivPublicWs = null;
let derivPublicReconnect = null;

export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL} (no auth, no AppID)`);
  try {
    derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL);
  } catch (e) {
    log('Public WS create fail: ' + e.message);
    schedulePublicReconnect();
    return;
  }
  derivPublicWs.on('open', () => {
    log(`Public WS open - subscribing R_100 ticks ONLY`);
    try {
      derivPublicWs.send(JSON.stringify({ ticks: 'R_100', subscribe: 1, req_id: 1 }));
    } catch (e) {
      log('Subscribe fail: ' + e.message);
    }
    if (derivPublicWs._keepalive) clearInterval(derivPublicWs._keepalive);
    derivPublicWs._keepalive = setInterval(() => {
      try {
        if (derivPublicWs && derivPublicWs.readyState === WebSocket.OPEN) {
          derivPublicWs.send(JSON.stringify({ ping: 1, req_id: 999 }));
          try { derivPublicWs.ping(); } catch {}
        }
      } catch {}
    }, 25000);
  });
  derivPublicWs.on('message', async (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || 'R_100';
      if (sym !== 'R_100') return;
      const price = Number(msg.tick.quote);
      if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1;
      deriv.lastPollAt = Date.now();
      deriv.lastPollError = null;
      deriv.connected = true;
      await onDerivPrice(price);
    }
    if (msg.error) {
      log(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
    }
  });
  derivPublicWs.on('close', (code, reason) => {
    if (derivPublicWs && derivPublicWs._keepalive) {
      clearInterval(derivPublicWs._keepalive);
      derivPublicWs._keepalive = null;
    }
    deriv.connected = false;
    derivPublicWs = null;
    log(`Public WS closed code:${code} reason:${String(reason).slice(0, 100)} - reconnect in 10s`);
    schedulePublicReconnect(10000);
  });
  derivPublicWs.on('error', (err) => {
    log(`Public WS error: ${err.message}`);
  });
}

function schedulePublicReconnect(delay = 10000) {
  if (derivPublicReconnect) return;
  derivPublicReconnect = setTimeout(() => {
    derivPublicReconnect = null;
    derivPublicWs = null;
    connectDerivPublic();
  }, delay);
}

// ---- Balance - EXACT from V14.6 ----
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [
    data.balance, data.data?.balance, data.data?.amount, data.account?.balance,
    data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance,
    data.data?.balance_amount, data.result?.balance,
  ];
  for (const c of cand) {
    const n = Number(c);
    if (Number.isFinite(n) && n >= 0) return n;
  }
  if (Array.isArray(data.data)) {
    for (const a of data.data) {
      const n = Number(a?.balance);
      if (Number.isFinite(n)) return n;
    }
  }
  if (Array.isArray(data.accounts)) {
    for (const a of data.accounts) {
      if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) {
        const n = Number(a.balance);
        if (Number.isFinite(n)) return n;
      }
    }
    const n = Number(data.accounts[0]?.balance);
    if (Number.isFinite(n)) return n;
  }
  return null;
}

async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) return null;
  const urls = [
    `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`,
    `${DERIV_REST_BASE}/trading/v1/options/accounts`,
  ];
  for (const url of urls) {
    try {
      const res = await fetch(url, {
        headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': DERIV_APP_ID, 'Content-Type': 'application/json' },
        signal: AbortSignal.timeout(8000),
      });
      const text = await res.text();
      let data = {};
      try { data = JSON.parse(text); } catch {}
      if (!res.ok) continue;
      const bal = extractDerivBalance(data);
      if (bal !== null) {
        deriv.balance = bal;
        const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency;
        if (cur) deriv.currency = cur;
        return bal;
      }
    } catch {}
  }
  return null;
}

async function derivRestBuy(contractType, tickPrice) {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  if (!DERIV_APP_ID) throw new Error('Missing DERIV_APP_ID env - set UUID from developers.deriv.com');
  const modePath = DERIV_MODE === 'live' ? 'real' : 'demo';
  const url = `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-purchase/${modePath}`;
  const body = {
    contract_parameters: {
      amount: DERIV_DEFAULTS.STAKE,
      basis: 'stake',
      contract_type: contractType,
      currency: deriv.currency || 'USD',
      underlying_symbol: DERIV_DEFAULTS.SYMBOL,
      duration: DERIV_DEFAULTS.DURATION,
      duration_unit: DERIV_DEFAULTS.DURATION_UNIT,
    },
    accounts: [{ account_id: DERIV_ACCOUNT_ID, token: DERIV_TOKEN }],
  };
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Deriv-App-ID': DERIV_APP_ID },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  let data = {};
  try { data = JSON.parse(text); } catch { data = {}; }
  if (!res.ok) {
    const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300);
    throw new Error(`Bulk-purchase HTTP ${res.status}: ${msg}`);
  }
  return data;
}

function extractContractResult(data) {
  if (!data || typeof data !== 'object') return null;
  const list = data.contracts || data.results || data.data?.contracts || data.data || [];
  const c = Array.isArray(list) ? list[0] : list;
  if (!c || typeof c !== 'object') return null;
  const id = c.contract_id || c.id || c.contractId || c.data?.contract_id || String(Date.now());
  const pnlRaw = c.profit ?? c.pnl ?? c.net_profit ?? c.profit_loss ?? null;
  const pnl = pnlRaw !== null && pnlRaw !== undefined ? Number(pnlRaw) : NaN;
  const buyPrice = Number(c.buy_price ?? c.stake ?? c.amount ?? DERIV_DEFAULTS.STAKE);
  const sellPrice = Number(c.sell_price ?? c.payout ?? c.exit_price ?? buyPrice + (Number.isFinite(pnl) ? pnl : 0));
  const isSold = c.is_sold === true || c.status === 'sold' || c.status === 'won' || c.status === 'lost' || Number.isFinite(pnl);
  return { id, pnl: Number.isFinite(pnl) ? pnl : null, buyPrice, sellPrice, isSold, raw: c };
}

function derivClearAfterTrade() {
  deriv.priceHistory = [];
  deriv.ema20 = null;
  deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) {
    deriv.cooldownUntil = waitUntil;
  }
  log(`Cleared tick history after trade - waiting 15s before scanning again`);
}

async function derivSettleTrade(contractType, tickPrice, buyData, balanceBefore, dbTradeId, tradeNumber) {
  const first = extractContractResult(buyData);
  const contractId = first ? first.id : String(Date.now());
  log(`Bought ${contractType} Contract ${contractId} | Waiting for settle to track result...`);
  let pnl = null;
  let balanceAfter = null;
  if (first && first.isSold && first.pnl !== null) {
    pnl = Number(first.pnl.toFixed(4));
    balanceAfter = await derivFetchBalance();
  } else {
    await new Promise((r) => setTimeout(r, 12000));
    for (let i = 0; i < 3; i++) {
      balanceAfter = await derivFetchBalance();
      if (balanceAfter !== null) break;
      await new Promise((r) => setTimeout(r, 3000));
    }
    if (balanceBefore !== null && balanceAfter !== null) {
      pnl = Number((balanceAfter - balanceBefore).toFixed(4));
    }
  }
  if (pnl === null) {
    log(`Trade ${contractId} finished but balance fetch failed - kept as PLACED, NOT counted. Check Deriv app. Balance before: ${balanceBefore}`);
    deriv.lastResult = { type: contractType, pnl: null, outcome: 'PLACED', entry: tickPrice, contractId: String(contractId), at: new Date().toISOString() };
    await deps.updateDerivTradeResult(dbTradeId, 0, 'PLACED', deriv.lastPrice || tickPrice);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    derivClearAfterTrade();
    await deps.saveDerivToDb();
    return;
  }
  const win = pnl > 0;
  const outcome = win ? 'WIN' : 'LOSS';
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
  if (win) { deriv.winsToday += 1; deriv.consecutiveLosses = 0; }
  else { deriv.lossesToday += 1; deriv.consecutiveLosses += 1; }
  deriv.lastResult = { type: contractType, pnl, outcome, entry: tickPrice, exit: deriv.lastPrice || tickPrice, contractId: String(contractId), balanceBefore, balanceAfter, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, deriv.lastPrice || tickPrice);
  log(`${outcome} ${contractType} | PnL $${pnl} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) {
    deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
    log(`3 losses in a row - Deriv PAUSED 15m`);
  }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) {
    deriv.dailyStoppedReason = 'PROFIT';
    log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today - PROFIT LOCKED`);
  }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) {
    deriv.dailyStoppedReason = 'LOSS';
    log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today`);
  }
  deriv.inTrade = false;
  deriv.currentContractId = null;
  deriv.currentType = null;
  await deps.saveDerivToDb();
}

export async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) return;
  deriv.inTrade = true;
  deriv.currentType = contractType;
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    log(`${contractType === 'CALL' ? 'BUY UP (CALL)' : 'BUY DOWN (PUT)'} | Stake $${DERIV_DEFAULTS.STAKE} | R_100 @ ${tickPrice} | 3 ticks | REST bulk-purchase | Bal before: ${balanceBefore ?? 'unknown'}`);
    const data = await derivRestBuy(contractType, tickPrice);
    const c = extractContractResult(data);
    deriv.currentContractId = c ? c.id : String(Date.now());
    deriv.tradesToday += 1;
    const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({
      tradeNumber,
      date: deriv.currentDate || deps.getLagosTimeInfo().dateStr,
      symbol: DERIV_DEFAULTS.SYMBOL,
      type: contractType,
      stake: DERIV_DEFAULTS.STAKE,
      entryPrice: tickPrice,
      exitPrice: tickPrice,
      pnl: 0,
      outcome: 'PLACED',
      contractId: String(deriv.currentContractId),
      closedAt: new Date().toISOString(),
    });
    await derivSettleTrade(contractType, tickPrice, data, balanceBefore, dbTradeId, tradeNumber);
  } catch (e) {
    log(`Trade fail: ${e.message}`);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    deriv.cooldownUntil = Date.now() + 30 * 1000;
    await deps.saveDerivToDb();
  }
}

// STREAK 3 REVERSAL - EXACT from V14.6
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price;
  deriv.lastTickAt = Date.now();
  deriv.priceHistory.push(price);
  if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = deps.getLagosTimeInfo();
  if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) return;
  if (deriv.inTrade) return;
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) {
    deriv.cooldownUntil = null;
    deriv.consecutiveLosses = 0;
    await deps.saveDerivToDb();
  }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (deriv.dailyStoppedReason) return;
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return;
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return;
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) return;
  if (deriv.priceHistory.length < 4) {
    deriv.lastSignal = `Building history: ${deriv.priceHistory.length}/4 ticks - waiting`;
    return;
  }
  const h = deriv.priceHistory.slice(-4);
  const m1 = h[1] - h[0];
  const m2 = h[2] - h[1];
  const m3 = h[3] - h[2];
  const upCount = [m1, m2, m3].filter((m) => m > 0).length;
  const downCount = [m1, m2, m3].filter((m) => m < 0).length;
  const flatCount = [m1, m2, m3].filter((m) => m === 0).length;
  const allUp = upCount === 3 || (upCount === 2 && flatCount === 1);
  const allDown = downCount === 3 || (downCount === 2 && flatCount === 1);
  if (!allUp && !allDown) {
    deriv.lastSignal = `Mixed ticks ${h.map((p) => p.toFixed(2)).join(' -> ')} - WAIT`;
    return;
  }
  const totalMove = Math.abs(h[3] - h[0]);
  if (totalMove < DERIV_DEFAULTS.MIN_MOVE) {
    deriv.lastSignal = `Streak ${allUp ? 'UP' : 'DOWN'} x3 but move ${totalMove.toFixed(2)} < ${DERIV_DEFAULTS.MIN_MOVE} - WAIT (flat)`;
    return;
  }
  if (allUp) {
    deriv.lastSignal = `REVERSAL STREAK UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY DOWN (PUT) 3 ticks`;
    await derivPlaceTrade('PUT', price);
  } else if (allDown) {
    deriv.lastSignal = `REVERSAL STREAK DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY UP (CALL) 3 ticks`;
    await derivPlaceTrade('CALL', price);
  }
}