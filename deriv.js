// ==========================================
// deriv.js - V15.1 DERIV ONLY - MULTIPLIERS + SESSIONS - WS PROPOSAL FIX
// ONLY FIX: Bulk-purchase REST -> WS Proposal Buy + Sell
// EVERYTHING ELSE SAME AS V15 - Streak 3, Sessions, Daily, Stop -$0.25, Trailing 2 falls
// DERIV: R_100 STREAK 3 REVERSAL + MULTIPLIERS x50 + 1 AT A TIME
// DERIV PRICE: Persistent Public WS api.derivws.com + Ping 25s - NO AppID needed for price
// DERIV TRADE: WS Proposal -> Buy -> Sell via wss://ws.derivws.com/websockets/v3?app_id=UUID + authorize token
// DERIV EXIT: Stop Loss -$0.25 + Trailing Exit 2 adverse ticks while in profit
// SESSION: Every 2h Lagos clock, Session +$2 / -$1 -> PAUSE until next session
// DAILY: Daily +$5 / -$3 -> STOP for whole day
// AFTER TRADE: Let trade finish even if session time reaches - NO force close on session end
// index.js NOT TOUCHED - Same exports, same deps, same dashboard shape
// ==========================================
import WebSocket from 'ws';

// ---- Deps injected from index.js (so no logic changes in index.js) ----
let deps = null;

export function setDerivDeps(d) {
  deps = d;
}

function log(m) {
  if (deps && deps.addDerivLog) {
    deps.addDerivLog(m);
  }
}

// ==========================================
// 1. DERIV DEFAULTS - V15.1 - SAME AS V15
// ==========================================
export const DERIV_DEFAULTS = {
  SYMBOL: 'R_100',
  STAKE: Number(process.env.DERIV_STAKE || 0.35),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 50),
  STREAK: 3,
  EMA_PERIOD: 20,
  MIN_MOVE: 0.5,
  POST_TRADE_WAIT_MS: 15000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: 3.00,
  DAILY_PROFIT: 5.00,
  SESSION_LOSS: 1.00,
  SESSION_PROFIT: 2.00,
  STOP_LOSS: 0.25,
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};

export const DERIV_TOKEN = process.env.DERIV_TOKEN || '';
export const DERIV_MODE = (process.env.DERIV_MODE || 'demo').toLowerCase();
export const DERIV_APP_ID = process.env.DERIV_APP_ID || '';
export const DERIV_ACCOUNT_ID = process.env.DERIV_ACCOUNT_ID || '';
export const DERIV_REST_BASE = (process.env.DERIV_REST_BASE || 'https://api.derivws.com').replace(/\/+$/, '');

// V14.3 FIX: New public WS, NO AppID in URL - this is the one that connected before
export const DERIV_PUBLIC_WS_URL = `wss://ws.derivws.com/websockets/v3?app_id=${DERIV_APP_ID}`;

// V15.1 FIX: Trading WS for proposal buy + sell - uses your UUID AppID + authorize token
export const DERIV_TRADE_WS_URL = `wss://ws.derivws.com/websockets/v3?app_id=${DERIV_APP_ID}`;

// ==========================================
// 2. DERIV STATE - V15 - SAME
// ==========================================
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
  sessionId: '',
  sessionPnl: 0,
  sessionTrades: 0,
  sessionWins: 0,
  sessionLosses: 0,
  sessionStoppedReason: null,
  sessionEndsAt: null,
  entryPrice: null,
  livePnl: 0,
  peakPnl: 0,
  adverseCount: 0,
  lastTradePrice: null,
  tradeStartedAt: null,
  tradeReason: null,
};

export function setDerivState(next) {
  deriv = {
    ...deriv,
    ...next,
  };
}

export function getDerivState() {
  return deriv;
}

// V14.5: EMA REMOVED - kept as stub for backward compat, always returns null
export function calcDerivEMA20(prices, prevEma) {
  return null;
}

// ==========================================
// 3. SESSION HELPERS - V15 - SAME
// ==========================================
function getSessionInfo() {
  const now = new Date();
  const dateStr = now.toLocaleDateString('en-CA', { timeZone: 'Africa/Lagos' });
  const hourStr = now.toLocaleTimeString('en-GB', { timeZone: 'Africa/Lagos', hour: '2-digit', hour12: false });
  const hour = parseInt(hourStr, 10);
  const sessionStartHour = Math.floor(hour / 2) * 2;
  const sessionEndHour = sessionStartHour + 2;
  const sessionId = `${dateStr}-${String(sessionStartHour).padStart(2, '0')}`;
  const sessionLabel = `${String(sessionStartHour).padStart(2, '0')}:00-${String(sessionEndHour % 24).padStart(2, '0')}:00`;
  return { dateStr, hour, sessionStartHour, sessionEndHour, sessionId, sessionLabel };
}

function resetSessionIfNeeded() {
  const info = getSessionInfo();
  if (deriv.sessionId !== info.sessionId) {
    const oldSessionId = deriv.sessionId;
    deriv.sessionId = info.sessionId;
    deriv.sessionPnl = 0;
    deriv.sessionTrades = 0;
    deriv.sessionWins = 0;
    deriv.sessionLosses = 0;
    deriv.sessionStoppedReason = null;
    deriv.sessionEndsAt = info.sessionLabel;
    if (oldSessionId) {
      log(`New session ${info.sessionLabel} Lagos started. Session PnL reset. Session Target: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
    } else {
      deriv.sessionEndsAt = info.sessionLabel;
    }
  }
}

export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) {
    try {
      const y = await deps.getDerivDailyReport(deriv.currentDate);
      log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`);
    } catch (e) {
    }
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
  deriv.sessionId = '';
  deriv.sessionPnl = 0;
  deriv.sessionTrades = 0;
  deriv.sessionWins = 0;
  deriv.sessionLosses = 0;
  deriv.sessionStoppedReason = null;
  deriv.sessionEndsAt = null;
  if (!deriv.inTrade) {
    deriv.entryPrice = null;
    deriv.livePnl = 0;
    deriv.peakPnl = 0;
    deriv.adverseCount = 0;
    deriv.lastTradePrice = null;
  }
  const info = getSessionInfo();
  deriv.sessionId = info.sessionId;
  deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Multiplier: x${DERIV_DEFAULTS.MULTIPLIER} | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}

// ==========================================
// 4. DERIV PUBLIC WS - PRICE ONLY - SAME AS V14.6
// ==========================================
let derivPublicWs = null;
let derivPublicReconnect = null;

export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) {
    return;
  }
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
    if (derivPublicWs._keepalive) {
      clearInterval(derivPublicWs._keepalive);
    }
    derivPublicWs._keepalive = setInterval(() => {
      try {
        if (derivPublicWs && derivPublicWs.readyState === WebSocket.OPEN) {
          derivPublicWs.send(JSON.stringify({ ping: 1, req_id: 999 }));
          try {
            derivPublicWs.ping();
          } catch {
          }
        }
      } catch {
      }
    }, 25000);
  });
  derivPublicWs.on('message', async (data) => {
    let msg;
    try {
      msg = JSON.parse(data.toString());
    } catch {
      return;
    }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') {
      return;
    }
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || 'R_100';
      if (sym !== 'R_100') {
        return;
      }
      const price = Number(msg.tick.quote);
      if (!Number.isFinite(price) || price <= 0) {
        return;
      }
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
  if (derivPublicReconnect) {
    return;
  }
  derivPublicReconnect = setTimeout(() => {
    derivPublicReconnect = null;
    derivPublicWs = null;
    connectDerivPublic();
  }, delay);
}

// ==========================================
// 5. DERIV BALANCE - SAME AS V14.6 - STILL REST FOR BALANCE ONLY
// Balance via REST is fine, only BUY + SELL moved to WS Proposal
// ==========================================
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') {
    return null;
  }
  const cand = [
    data.balance,
    data.data?.balance,
    data.data?.amount,
    data.account?.balance,
    data.data?.accounts?.[0]?.balance,
    data.accounts?.[0]?.balance,
    data.data?.balance_amount,
    data.result?.balance,
  ];
  for (const c of cand) {
    const n = Number(c);
    if (Number.isFinite(n) && n >= 0) {
      return n;
    }
  }
  if (Array.isArray(data.data)) {
    for (const a of data.data) {
      const n = Number(a?.balance);
      if (Number.isFinite(n)) {
        return n;
      }
    }
  }
  if (Array.isArray(data.accounts)) {
    for (const a of data.accounts) {
      if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) {
        const n = Number(a.balance);
        if (Number.isFinite(n)) {
          return n;
        }
      }
    }
    const n = Number(data.accounts[0]?.balance);
    if (Number.isFinite(n)) {
      return n;
    }
  }
  return null;
}

async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) {
    return null;
  }
  const urls = [
    `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`,
    `${DERIV_REST_BASE}/trading/v1/options/accounts`,
  ];
  for (const url of urls) {
    try {
      const res = await fetch(url, {
        headers: {
          Authorization: `Bearer ${DERIV_TOKEN}`,
          'Deriv-App-ID': DERIV_APP_ID,
          'Content-Type': 'application/json',
        },
        signal: AbortSignal.timeout(8000),
      });
      const text = await res.text();
      let data = {};
      try {
        data = JSON.parse(text);
      } catch {
      }
      if (!res.ok) {
        continue;
      }
      const bal = extractDerivBalance(data);
      if (bal !== null) {
        deriv.balance = bal;
        const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency;
        if (cur) {
          deriv.currency = cur;
        }
        return bal;
      }
    } catch {
    }
  }
  return null;
}

// ==========================================
// 6. DERIV WS PROPOSAL BUY + SELL - V15.1 ONLY FIX
// This whole section replaces REST bulk-purchase + REST sell
// Official Deriv flow: authorize -> proposal -> buy -> sell
// ==========================================
let derivTradeWs = null;
let derivTradeWsConnecting = null;
let derivTradeWsAuthorized = false;
let derivTradeReqId = 1000;
const derivTradePending = new Map();

function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    const reqId = ++derivTradeReqId;
    const payload = { ...obj, req_id: reqId };
    const timer = setTimeout(() => {
      if (derivTradePending.has(reqId)) {
        derivTradePending.delete(reqId);
        reject(new Error(`WS trade timeout req_id ${reqId} type ${obj.proposal ? 'proposal' : obj.buy ? 'buy' : obj.sell ? 'sell' : obj.authorize ? 'authorize' : 'unknown'}`));
      }
    }, 15000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try {
      derivTradeWs.send(JSON.stringify(payload));
    } catch (e) {
      clearTimeout(timer);
      derivTradePending.delete(reqId);
      reject(e);
    }
  });
}

function connectDerivTradeWs() {
  if (derivTradeWs && (derivTradeWs.readyState === WebSocket.OPEN || derivTradeWs.readyState === WebSocket.CONNECTING)) {
    return derivTradeWsConnecting || Promise.resolve(derivTradeWs);
  }
  if (!DERIV_APP_ID) {
    return Promise.reject(new Error('Missing DERIV_APP_ID env - set UUID from developers.deriv.com'));
  }
  if (!DERIV_TOKEN) {
    return Promise.reject(new Error('Missing DERIV_TOKEN env'));
  }
  derivTradeWsAuthorized = false;
  derivTradeWsConnecting = new Promise((resolve, reject) => {
    try {
      derivTradeWs = new WebSocket(DERIV_TRADE_WS_URL);
    } catch (e) {
      derivTradeWsConnecting = null;
      reject(e);
      return;
    }
    const timeout = setTimeout(() => {
      reject(new Error('Trade WS connect timeout'));
    }, 15000);
    derivTradeWs.on('open', async () => {
      try {
        const auth = await derivTradeWsSend({ authorize: DERIV_TOKEN });
        if (auth.error) {
          clearTimeout(timeout);
          derivTradeWsConnecting = null;
          reject(new Error(`Authorize failed: ${auth.error.code} - ${auth.error.message}`));
          return;
        }
        derivTradeWsAuthorized = true;
        deriv.loginid = auth.authorize?.loginid || deriv.loginid;
        clearTimeout(timeout);
        derivTradeWsConnecting = null;
        resolve(derivTradeWs);
      } catch (e) {
        clearTimeout(timeout);
        derivTradeWsConnecting = null;
        reject(e);
      }
    });
    derivTradeWs.on('message', (data) => {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch {
        return;
      }
      if (msg.msg_type === 'ping' || msg.msg_type === 'pong') {
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) {
        const p = derivTradePending.get(reqId);
        derivTradePending.delete(reqId);
        clearTimeout(p.timer);
        p.resolve(msg);
        return;
      }
      // Unsolicited: proposal_open_contract updates, ignore - we use balance + live estimate for PnL
    });
    derivTradeWs.on('close', () => {
      derivTradeWs = null;
      derivTradeWsAuthorized = false;
      derivTradeWsConnecting = null;
      for (const [, p] of derivTradePending) {
        clearTimeout(p.timer);
        p.reject(new Error('Trade WS closed'));
      }
      derivTradePending.clear();
    });
    derivTradeWs.on('error', (err) => {
      log(`Trade WS error: ${err.message}`);
    });
  });
  return derivTradeWsConnecting;
}

async function ensureTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) {
    return;
  }
  if (derivTradeWs) {
    try {
      derivTradeWs.close();
    } catch {
    }
    derivTradeWs = null;
    derivTradeWsAuthorized = false;
    derivTradeWsConnecting = null;
  }
  await connectDerivTradeWs();
}

// WS Proposal Buy - replaces derivRestBuy
// Step 1: proposal for MULTUP / MULTDOWN, amount $0.35, multiplier x50
// Step 2: buy with proposal id + price $0.35
// Returns { contractId, buyData }
async function derivWsBuy(contractType, tickPrice) {
  if (!DERIV_ACCOUNT_ID) {
    throw new Error('Missing DERIV_ACCOUNT_ID env');
  }
  if (!DERIV_TOKEN) {
    throw new Error('Missing DERIV_TOKEN env');
  }
  if (!DERIV_APP_ID) {
    throw new Error('Missing DERIV_APP_ID env - set UUID from developers.deriv.com');
  }
  await ensureTradeWs();
  // Step 1 - Proposal
  const proposalRes = await derivTradeWsSend({
    proposal: 1,
    amount: DERIV_DEFAULTS.STAKE,
    basis: 'stake',
    contract_type: contractType,
    currency: deriv.currency || 'USD',
    symbol: DERIV_DEFAULTS.SYMBOL,
    multiplier: DERIV_DEFAULTS.MULTIPLIER,
  });
  if (proposalRes.error) {
    throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  }
  const proposalId = proposalRes.proposal?.id;
  const proposalPrice = proposalRes.proposal?.ask_price ?? DERIV_DEFAULTS.STAKE;
  if (!proposalId) {
    throw new Error(`Proposal failed: no proposal id in ${JSON.stringify(proposalRes).slice(0, 300)}`);
  }
  log(`WS Proposal OK: ${contractType} id ${proposalId} ask $${proposalPrice} | R_100 @ ${tickPrice}`);
  // Step 2 - Buy
  const buyRes = await derivTradeWsSend({
    buy: proposalId,
    price: DERIV_DEFAULTS.STAKE,
  });
  if (buyRes.error) {
    throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  }
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId;
  if (!contractId) {
    throw new Error(`Buy failed: no contract_id in ${JSON.stringify(buyRes).slice(0, 300)}`);
  }
  return { contractId: String(contractId), buyData: buyRes.buy };
}

// WS Sell - replaces derivRestSell
// Deriv WS: { sell: contract_id, price: 0 } - price 0 = market sell now
async function derivWsSell(contractId) {
  if (!contractId) {
    return null;
  }
  try {
    await ensureTradeWs();
    const sellRes = await derivTradeWsSend({
      sell: String(contractId),
      price: 0,
    });
    if (sellRes.error) {
      log(`WS Sell warn: ${sellRes.error.code} - ${sellRes.error.message} - will still close locally with balance-diff`);
      return null;
    }
    return sellRes.sell || sellRes;
  } catch (e) {
    log(`WS Sell warn: ${e.message} - will still close locally with balance-diff`);
    return null;
  }
}

function extractContractResult(data) {
  if (!data || typeof data !== 'object') {
    return null;
  }
  const list = data.contracts || data.results || data.data?.contracts || data.data || [];
  const c = Array.isArray(list) ? list[0] : list;
  if (!c || typeof c !== 'object') {
    return null;
  }
  const id = c.contract_id || c.id || c.contractId || c.data?.contract_id || String(Date.now());
  const pnlRaw = c.profit ?? c.pnl ?? c.net_profit ?? c.profit_loss ?? null;
  const pnl = pnlRaw !== null && pnlRaw !== undefined ? Number(pnlRaw) : NaN;
  const buyPrice = Number(c.buy_price ?? c.stake ?? c.amount ?? DERIV_DEFAULTS.STAKE);
  const sellPrice = Number(c.sell_price ?? c.payout ?? c.exit_price ?? buyPrice + (Number.isFinite(pnl) ? pnl : 0));
  const isSold = c.is_sold === true || c.status === 'sold' || c.status === 'won' || c.status === 'lost' || Number.isFinite(pnl);
  return {
    id,
    pnl: Number.isFinite(pnl) ? pnl : null,
    buyPrice,
    sellPrice,
    isSold,
    raw: c,
  };
}

// V15 - Live PnL for Multipliers, estimated from price move - SAME
function calcLivePnl(currentPrice) {
  if (!deriv.entryPrice || !deriv.currentType) {
    return 0;
  }
  const entry = Number(deriv.entryPrice);
  const stake = Number(DERIV_DEFAULTS.STAKE);
  const mult = Number(DERIV_DEFAULTS.MULTIPLIER);
  let pnl = 0;
  if (deriv.currentType === 'MULTUP') {
    pnl = stake * mult * ((currentPrice - entry) / entry);
  } else if (deriv.currentType === 'MULTDOWN') {
    pnl = stake * mult * ((entry - currentPrice) / entry);
  }
  if (pnl < -stake) {
    pnl = -stake;
  }
  return Number(pnl.toFixed(4));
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

// ==========================================
// 7. DERIV CLOSE + SETTLE - V15 - SAME, ONLY SELL CALL CHANGED TO WS
// ==========================================
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) {
    return;
  }
  const contractId = deriv.currentContractId;
  const contractType = deriv.currentType;
  const entryPrice = deriv.entryPrice;
  const balanceBefore = await derivFetchBalance();
  // V15.1 FIX: WS Sell instead of REST Sell
  const sellData = await derivWsSell(contractId);
  // Small wait for Deriv to settle sell
  await new Promise((r) => setTimeout(r, 2000));
  const balanceAfter = await derivFetchBalance();
  let pnl = null;
  // If WS Sell returned profit directly, use it first
  const sellPnlRaw = sellData?.profit ?? sellData?.sold_for ?? null;
  if (sellPnlRaw !== null && sellPnlRaw !== undefined && Number.isFinite(Number(sellPnlRaw))) {
    // sold_for is total return, profit = sold_for - stake
    if (sellData.sold_for !== undefined && sellData.profit === undefined) {
      pnl = Number((Number(sellData.sold_for) - Number(DERIV_DEFAULTS.STAKE)).toFixed(4));
    } else {
      pnl = Number(Number(sellPnlRaw).toFixed(4));
    }
  }
  if (pnl === null) {
    if (balanceBefore !== null && balanceAfter !== null) {
      pnl = Number((balanceAfter - balanceBefore).toFixed(4));
      if (pnl < -0.50 || pnl > 3.00) {
        pnl = calcLivePnl(exitPrice);
        log(`Balance-diff $${Number((balanceAfter - balanceBefore).toFixed(4))} out of range, using live estimate $${pnl} instead`);
      }
    } else {
      pnl = calcLivePnl(exitPrice);
    }
  }
  if (pnl === null || !Number.isFinite(pnl)) {
    pnl = calcLivePnl(exitPrice);
  }
  const win = pnl > 0;
  const outcome = win ? 'WIN' : 'LOSS';
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
  deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4));
  deriv.sessionTrades += 1;
  if (win) {
    deriv.winsToday += 1;
    deriv.sessionWins += 1;
    deriv.consecutiveLosses = 0;
  } else {
    deriv.lossesToday += 1;
    deriv.sessionLosses += 1;
    deriv.consecutiveLosses += 1;
  }
  deriv.lastResult = {
    type: contractType,
    pnl,
    outcome,
    entry: entryPrice,
    exit: exitPrice,
    contractId: String(contractId),
    balanceBefore,
    balanceAfter,
    exitReason,
    at: new Date().toISOString(),
  };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice);
  log(`${outcome} ${contractType} ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl} Trades:${deriv.sessionTrades}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) {
    deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
    log(`3 losses in a row - Deriv PAUSED 15m`);
  }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) {
    deriv.sessionStoppedReason = 'PROFIT';
    log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit (Session: $${deriv.sessionPnl}) - Deriv PAUSED until next 2h session ${deriv.sessionEndsAt}`);
  }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) {
    deriv.sessionStoppedReason = 'LOSS';
    log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit (Session: $${deriv.sessionPnl}) - Deriv PAUSED until next 2h session ${deriv.sessionEndsAt}`);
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
  deriv.entryPrice = null;
  deriv.livePnl = 0;
  deriv.peakPnl = 0;
  deriv.adverseCount = 0;
  deriv.lastTradePrice = null;
  deriv.tradeStartedAt = null;
  deriv.tradeReason = null;
  deriv._dbTradeId = null;
  await deps.saveDerivToDb();
}

// V15 - Live monitoring - SAME
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) {
    return;
  }
  const livePnl = calcLivePnl(currentPrice);
  deriv.livePnl = livePnl;
  if (livePnl > deriv.peakPnl) {
    deriv.peakPnl = livePnl;
  }
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) {
    log(`STOP LOSS hit: Live PnL $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Entry ${deriv.entryPrice} -> Now ${currentPrice} | Closing ${deriv.currentType}`);
    await derivCloseTrade('STOP_LOSS_-0.25', currentPrice, deriv._dbTradeId);
    return;
  }
  if (livePnl > 0.12) {
    let isAdverse = false;
    if (deriv.currentType === 'MULTUP') {
      if (deriv.lastTradePrice !== null && currentPrice < deriv.lastTradePrice) {
        isAdverse = true;
      }
    } else if (deriv.currentType === 'MULTDOWN') {
      if (deriv.lastTradePrice !== null && currentPrice > deriv.lastTradePrice) {
        isAdverse = true;
      }
    }
    if (isAdverse) {
      deriv.adverseCount += 1;
      log(`Trailing check: Profit $${livePnl} > $0.12, adverse tick ${deriv.adverseCount}/2 | Price ${deriv.lastTradePrice} -> ${currentPrice}`);
    } else {
      if (deriv.adverseCount > 0) {
        log(`Trailing check: Favourable tick, adverse count reset ${deriv.adverseCount} -> 0 | Live PnL $${livePnl}`);
      }
      deriv.adverseCount = 0;
    }
    if (deriv.adverseCount >= 2) {
      log(`TRAILING EXIT: Profit $${livePnl} > $0.12 + 2 adverse ticks in a row -> Closing ${deriv.currentType} immediately, taking profit`);
      await derivCloseTrade('TRAILING_2_FALLS_IN_PROFIT', currentPrice, deriv._dbTradeId);
      return;
    }
  } else {
    deriv.adverseCount = 0;
  }
  deriv.lastTradePrice = currentPrice;
}

export async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) {
    return;
  }
  deriv.inTrade = true;
  deriv.currentType = contractType;
  deriv.entryPrice = tickPrice;
  deriv.livePnl = 0;
  deriv.peakPnl = 0;
  deriv.adverseCount = 0;
  deriv.lastTradePrice = tickPrice;
  deriv.tradeStartedAt = Date.now();
  deriv.tradeReason = contractType;
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    const label = contractType === 'MULTUP' ? 'BUY UP (MULTUP x50)' : 'BUY DOWN (MULTDOWN x50)';
    log(`${label} | Stake $${DERIV_DEFAULTS.STAKE} | Multiplier x${DERIV_DEFAULTS.MULTIPLIER} | R_100 @ ${tickPrice} | Stop Loss -$${DERIV_DEFAULTS.STOP_LOSS} | Trailing: 2 adverse ticks in profit -> exit | WS Proposal Buy | Bal before: ${balanceBefore ?? 'unknown'}`);
    // V15.1 FIX: WS Proposal Buy instead of REST bulk-purchase
    const bought = await derivWsBuy(contractType, tickPrice);
    deriv.currentContractId = bought.contractId;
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
    deriv._dbTradeId = dbTradeId;
    log(`Bought ${contractType} Contract ${deriv.currentContractId} | Entry ${tickPrice} | Now monitoring live: Stop -$0.25, Trailing 2 falls in profit`);
    await deps.saveDerivToDb();
  } catch (e) {
    log(`Trade fail: ${e.message}`);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    deriv.entryPrice = null;
    deriv.livePnl = 0;
    deriv.peakPnl = 0;
    deriv.adverseCount = 0;
    deriv.lastTradePrice = null;
    deriv.cooldownUntil = Date.now() + 30 * 1000;
    await deps.saveDerivToDb();
  }
}

// ==========================================
// 8. DERIV PRICE HANDLER - V15 - SAME
// ==========================================
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) {
    return;
  }
  deriv.lastPrice = price;
  deriv.lastTickAt = Date.now();
  deriv.priceHistory.push(price);
  if (deriv.priceHistory.length > 200) {
    deriv.priceHistory.shift();
  }
  const { dateStr } = deps.getLagosTimeInfo();
  if (deriv.currentDate !== dateStr) {
    await resetDerivDaily(dateStr);
  }
  resetSessionIfNeeded();
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) {
    return;
  }
  if (deriv.inTrade) {
    await checkMultipliersExit(price);
    return;
  }
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) {
    deriv.cooldownUntil = null;
    deriv.consecutiveLosses = 0;
    await deps.saveDerivToDb();
  }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) {
    return;
  }
  if (deriv.dailyStoppedReason) {
    return;
  }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) {
    return;
  }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) {
    return;
  }
  if (deriv.sessionStoppedReason) {
    deriv.lastSignal = `Session ${deriv.sessionEndsAt} PAUSED: ${deriv.sessionStoppedReason} Session PnL $${deriv.sessionPnl} - waiting next session`;
    return;
  }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) {
    return;
  }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) {
    return;
  }
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) {
    return;
  }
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
    deriv.lastSignal = `REVERSAL STREAK UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY DOWN (MULTDOWN x${DERIV_DEFAULTS.MULTIPLIER})`;
    await derivPlaceTrade('MULTDOWN', price);
  } else if (allDown) {
    deriv.lastSignal = `REVERSAL STREAK DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY UP (MULTUP x${DERIV_DEFAULTS.MULTIPLIER})`;
    await derivPlaceTrade('MULTUP', price);
  }
}