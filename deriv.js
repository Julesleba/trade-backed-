// ==========================================
// deriv.js - V15.5-SNAPBACK-R100 - Tiny Snapback / Fade - R_100 Volatility 100
// Same as V15.4, numbers loosened so signals actually fire (V15.4 = 1 signal / 58h):
// 1. VOLATILITY: High-Low last 15 ticks >= 0.06%
// 2. SNAPBACK DISTANCE: Price at least 0.05% from EMA20
// 3. EMA SLOPE BLOCK: EMA20 moved more than 0.10% in 20 ticks = trend, BLOCK fade
// 4. ENTRY: Jump at least 0.04% in 5 ticks + tick back at least 0.01% towards EMA
//    Jump UP + tick back DOWN = MULTDOWN | Drop DOWN + tick back UP = MULTUP
// 5. Bot Stop only, STEP LOCK, wait 20s, NO time stop
// Config: Stake $1 live x100, Daily +$3 / -$2, Session +$0.30 / -$0.50, 3 losses = 15m pause
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) deps.addDerivLog(m); }

export const DERIV_DEFAULTS = {
  SYMBOL: 'R_100',
  FALLBACK_SYMBOL: 'R_100',
  STAKE: Math.max(Number(process.env.DERIV_STAKE || 5.00), 1.00),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 100),
  STREAK: 3,
  EMA_PERIOD: 20,
  VOLATILITY_TICKS: 15,
  VOLATILITY_MIN_PCT: Number(process.env.DERIV_VOL_MIN_PCT || 0.06),
  SNAPBACK_DIST_PCT: Number(process.env.DERIV_SNAPBACK_DIST_PCT || 0.05),
  SNAPBACK_JUMP_TICKS: 5,
  SNAPBACK_JUMP_MIN_PCT: Number(process.env.DERIV_SNAPBACK_JUMP_MIN_PCT || 0.04),
  SNAPBACK_TICKBACK_MIN_PCT: Number(process.env.DERIV_SNAPBACK_TICKBACK_MIN_PCT || 0.01),
  EMA_SLOPE_TICKS: 20,
  EMA_SLOPE_MAX_PCT: Number(process.env.DERIV_EMA_SLOPE_MAX_PCT || 0.10),
  BREAKOUT_LOOKBACK: 10,
  POST_TRADE_WAIT_MS: 20000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 2.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 3.00),
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
  STOP_LOSS: Number(process.env.DERIV_STOP_LOSS || 0.10),
  LOCK_AT: Number(process.env.DERIV_LOCK_AT || 0.03),
  LOCK_ARM_ABOVE: Number(process.env.DERIV_LOCK_AT || 0.03),
  LOCK_STEP: Number(process.env.DERIV_LOCK_STEP || 0.03),
  LOCK_BUFFER: Number(process.env.DERIV_LOCK_BUFFER || 0.02),
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};

export function getDerivRisk() {
  return { stake: DERIV_DEFAULTS.STAKE, multiplier: DERIV_DEFAULTS.MULTIPLIER, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, dailyProfit: DERIV_DEFAULTS.DAILY_PROFIT, dailyLoss: DERIV_DEFAULTS.DAILY_LOSS };
}
export function setDerivRisk(next = {}) {
  const prev = getDerivRisk();
  if (next.stopLoss !== undefined) {
    const v = Number(next.stopLoss);
    if (!Number.isFinite(v) || v <= 0 || v > 5) return { ok: false, error: 'Stop Loss must be 0.01 - 5.00' };
    DERIV_DEFAULTS.STOP_LOSS = Number(v.toFixed(4));
  }
  if (next.lockAt !== undefined) {
    const v = Number(next.lockAt);
    if (!Number.isFinite(v) || v <= 0 || v > 5) return { ok: false, error: 'Lock Profit must be 0.01 - 5.00' };
    DERIV_DEFAULTS.LOCK_AT = Number(v.toFixed(4)); DERIV_DEFAULTS.LOCK_ARM_ABOVE = Number(v.toFixed(4));
  }
  if (next.lockStep !== undefined) {
    const v = Number(next.lockStep);
    if (!Number.isFinite(v) || v <= 0 || v > 1) return { ok: false, error: 'Lock Step must be 0.01 - 1.00' };
    DERIV_DEFAULTS.LOCK_STEP = Number(v.toFixed(4));
  }
  if (next.lockBuffer !== undefined) {
    const v = Number(next.lockBuffer);
    if (!Number.isFinite(v) || v < 0 || v > 1) return { ok: false, error: 'Buffer must be 0 - 1.00' };
    DERIV_DEFAULTS.LOCK_BUFFER = Number(v.toFixed(4));
  }
  log(`ADMIN RISK UPDATED: Stop Loss $${prev.stopLoss} -> $${DERIV_DEFAULTS.STOP_LOSS} | Lock Profit $${prev.lockAt} -> $${DERIV_DEFAULTS.LOCK_AT} | Step $${DERIV_DEFAULTS.LOCK_STEP} | Buffer $${DERIV_DEFAULTS.LOCK_BUFFER} | Applies to NEXT trades`);
  if (deps && deps.saveDerivToDb) deps.saveDerivToDb().catch(() => {});
  return { ok: true, prev, now: getDerivRisk() };
}

let resolvedSymbol = DERIV_DEFAULTS.SYMBOL;
function getSymbol() { return resolvedSymbol; }
export const DERIV_TOKEN = process.env.DERIV_TOKEN || '';
export const DERIV_MODE = (process.env.DERIV_MODE || 'demo').toLowerCase();
export const DERIV_APP_ID = process.env.DERIV_APP_ID || '';
export const DERIV_ACCOUNT_ID = process.env.DERIV_ACCOUNT_ID || '';
export const DERIV_REST_BASE = (process.env.DERIV_REST_BASE || 'https://api.derivws.com').replace(/\/+$/, '');
export const DERIV_PUBLIC_WS_URL = 'wss://api.derivws.com/trading/v1/options/ws/public';
export const DERIV_WS_FALLBACK_APP_ID = '1089';
function getLegacyTradeWsUrl(appId) { return `wss://ws.derivws.com/websockets/v3?app_id=${appId}`; }

export let deriv = {
  isRunning: true, enabled: !!DERIV_TOKEN, connected: false, loginid: null, balance: 0, currency: 'USD',
  lastPrice: null, priceHistory: [], emaHistory: [], emaSlope: null, referencePrice: null, ema20: null, inTrade: false, currentContractId: null,
  currentType: null, currentStake: DERIV_DEFAULTS.STAKE, tradesToday: 0, winsToday: 0, lossesToday: 0,
  consecutiveLosses: 0, dailyPnl: 0, currentDate: '', cooldownUntil: null, lastResult: null, lastTickAt: null,
  lastSignal: null, lastPollAt: null, lastPollError: null, pollCount: 0, dailyStoppedReason: null,
  sessionId: '', sessionPnl: 0, sessionTrades: 0, sessionWins: 0, sessionLosses: 0, sessionStoppedReason: null,
  sessionEndsAt: null, entryPrice: null, livePnl: 0, peakPnl: 0, adverseCount: 0, lastTradePrice: null,
  tradeStartedAt: null, tradeReason: null, tradeMode: null,
  lastBalanceError: null, lastBalanceAt: null,
  lockArmed: false, stepLockLevel: null, serverClosedInfo: null, closeRetryCount: 0,
  tradePeakPrice: null, tradeLowPrice: null, tradeTickCount: 0,
  tradePeakPnl: 0, tradeFallFromPeak: 0, tradeStepHistory: [],
  tradeLowestPnl: 0, derivRealPnl: null, derivRealPnlAt: null, derivEntrySpot: null,
  ema20Value: null, volatilityPct: null, lastEntryKind: null,
};
let derivClosing = false;
let bootFreshDone = false;

export function setDerivState(next) {
  if (next.risk) { try { setDerivRisk(next.risk); } catch {} delete next.risk; }
  deriv = { ...deriv, ...next };
  if (!Array.isArray(deriv.emaHistory)) deriv.emaHistory = [];
}
export function getDerivState() { return { ...deriv, risk: getDerivRisk() }; }

export function calcDerivEMA20(prices, prevEma) {
  if (!prices || !prices.length) return prevEma || null;
  const k = 2 / (DERIV_DEFAULTS.EMA_PERIOD + 1);
  let ema = prevEma;
  if (ema === null || ema === undefined) {
    const seed = prices.slice(0, DERIV_DEFAULTS.EMA_PERIOD);
    if (seed.length < DERIV_DEFAULTS.EMA_PERIOD) return null;
    ema = seed.reduce((a, b) => a + b, 0) / seed.length;
    for (const p of prices.slice(DERIV_DEFAULTS.EMA_PERIOD)) ema = p * k + ema * (1 - k);
    return Number(ema.toFixed(4));
  }
  const last = prices[prices.length - 1];
  return Number((last * k + ema * (1 - k)).toFixed(4));
}
function updateEMA20(price) {
  if (deriv.ema20 === null || deriv.ema20 === undefined) {
    if (deriv.priceHistory.length >= DERIV_DEFAULTS.EMA_PERIOD) deriv.ema20 = calcDerivEMA20(deriv.priceHistory, null);
  } else {
    deriv.ema20 = calcDerivEMA20([price], deriv.ema20);
  }
  deriv.ema20Value = deriv.ema20;
  if (deriv.ema20 !== null && deriv.ema20 !== undefined) {
    if (!Array.isArray(deriv.emaHistory)) deriv.emaHistory = [];
    deriv.emaHistory.push(deriv.ema20); if (deriv.emaHistory.length > 200) deriv.emaHistory.shift();
    deriv.emaSlope = deriv.emaHistory.length > DERIV_DEFAULTS.EMA_SLOPE_TICKS
      ? Number((deriv.ema20 - deriv.emaHistory[deriv.emaHistory.length - 1 - DERIV_DEFAULTS.EMA_SLOPE_TICKS]).toFixed(4)) : null;
  }
  return deriv.ema20;
}
function getVolatilityPct() {
  const n = DERIV_DEFAULTS.VOLATILITY_TICKS;
  if (deriv.priceHistory.length < n) return null;
  const slice = deriv.priceHistory.slice(-n);
  const hi = Math.max(...slice); const lo = Math.min(...slice);
  if (!lo) return null;
  deriv.volatilityPct = Number((((hi - lo) / lo) * 100).toFixed(4));
  return deriv.volatilityPct;
}
function getSessionInfo() {
  const now = new Date();
  const dateStr = now.toLocaleDateString('en-CA', { timeZone: 'Africa/Lagos' });
  const hour = parseInt(now.toLocaleTimeString('en-GB', { timeZone: 'Africa/Lagos', hour: '2-digit', hour12: false }), 10);
  const sessionStartHour = Math.floor(hour / 2) * 2;
  const sessionEndHour = sessionStartHour + 2;
  return {
    dateStr, hour, sessionStartHour, sessionEndHour,
    sessionId: `${dateStr}-${String(sessionStartHour).padStart(2, '0')}`,
    sessionLabel: `${String(sessionStartHour).padStart(2, '0')}:00-${String(sessionEndHour % 24).padStart(2, '0')}:00`,
  };
}
function resetSessionIfNeeded() {
  const info = getSessionInfo();
  if (deriv.sessionId !== info.sessionId) {
    const old = deriv.sessionId;
    deriv.sessionId = info.sessionId; deriv.sessionPnl = 0; deriv.sessionTrades = 0;
    deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = info.sessionLabel;
    if (old) log(`New session ${info.sessionLabel} Lagos started. Session PnL reset.`);
  }
}
function clearTradeFields() {
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null;
  deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null;
  deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null;
  deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0;
  deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0;
  deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0;
  deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
}
function clearHistory() {
  deriv.priceHistory = []; deriv.emaHistory = []; deriv.emaSlope = null;
  deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
}

export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) {
    try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`); } catch {}
  }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.dailyStoppedReason = null;
  clearHistory();
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0;
  deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) clearTradeFields();
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv R_100 reset. Stake $${DERIV_DEFAULTS.STAKE} x${DERIV_DEFAULTS.MULTIPLIER} | Stop -$${DERIV_DEFAULTS.STOP_LOSS} | Lock $${DERIV_DEFAULTS.LOCK_AT}/${DERIV_DEFAULTS.LOCK_STEP}/${DERIV_DEFAULTS.LOCK_BUFFER}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log('ADMIN CLEAR DAILY LIMIT FAILED: Wrong code'); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  clearHistory();
  if (!deriv.inTrade) clearTradeFields();
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK | Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET | Journal KEPT`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
async function freshStartOnDeploy() {
  if (bootFreshDone) return;
  bootFreshDone = true;
  log('V15.5-SNAPBACK-R100 FRESH START: Closing ALL open trades, KEEPING records');
  try {
    const openIds = (await derivFetchOpenContractIds()) || [];
    log(`FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
    for (const id of openIds) {
      const balBefore = await derivFetchBalance();
      const sold = await derivWsSell(id);
      await new Promise((r) => setTimeout(r, 4000));
      const balAfter = await derivFetchBalance();
      const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
      log(`FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl}`);
    }
  } catch (e) { log(`FRESH START close-all failed (non-fatal): ${e.message}`); }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
  clearTradeFields(); clearHistory();
  derivClosing = false; deriv.consecutiveLosses = 0; deriv.cooldownUntil = null;
  deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  const info = getSessionInfo();
  deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
  log(`FRESH START DONE: KEPT Daily PnL $${prevDaily} Trades ${prevTrades} | R_100 Vol ${DERIV_DEFAULTS.VOLATILITY_MIN_PCT}% Dist ${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% Jump ${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN_PCT}% TickBack ${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN_PCT}% SlopeMax ${DERIV_DEFAULTS.EMA_SLOPE_MAX_PCT}%`);
  try { await deps.saveDerivToDb(); } catch {}
}

let derivPublicWs = null; let derivPublicReconnect = null; let publicSymbolDiscovered = false;
export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL}`);
  try { derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL); }
  catch (e) { log('Public WS create fail: ' + e.message); schedulePublicReconnect(); return; }
  derivPublicWs.on('open', () => {
    log('Public WS open - asking active_symbols first (to confirm R_100)');
    try { derivPublicWs.send(JSON.stringify({ active_symbols: 'brief', req_id: 2 })); } catch {}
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
    let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'active_symbols' && msg.active_symbols) {
      const list = msg.active_symbols.map((s) => typeof s === 'string' ? s : (s.symbol || s.underlying_symbol || s.underlying || s.name || '')).filter(Boolean);
      if (!publicSymbolDiscovered) {
        publicSymbolDiscovered = true;
        if (list.includes('R_100')) { resolvedSymbol = 'R_100'; log('AUTO-DISCOVER: R_100 found - trading Volatility 100'); }
        else { resolvedSymbol = 'R_100'; log('R_100 not in list, subscribing to R_100 anyway'); }
        try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch {}
      }
      return;
    }
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || getSymbol();
      if (sym !== getSymbol()) return;
      const price = Number(msg.tick.quote);
      if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1; deriv.lastPollAt = Date.now(); deriv.lastPollError = null; deriv.connected = true;
      await onDerivPrice(price);
    }
    if (msg.error) {
      log(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
      if (!publicSymbolDiscovered) {
        publicSymbolDiscovered = true; resolvedSymbol = 'R_100';
        try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch {}
      }
    }
  });
  derivPublicWs.on('close', (code) => {
    if (derivPublicWs && derivPublicWs._keepalive) clearInterval(derivPublicWs._keepalive);
    deriv.connected = false; derivPublicWs = null; publicSymbolDiscovered = false;
    log(`Public WS closed code:${code} - reconnect in 10s`); schedulePublicReconnect(10000);
  });
  derivPublicWs.on('error', (err) => log(`Public WS error: ${err.message}`));
}
function schedulePublicReconnect(delay = 10000) {
  if (derivPublicReconnect) return;
  derivPublicReconnect = setTimeout(() => { derivPublicReconnect = null; derivPublicWs = null; connectDerivPublic(); }, delay);
}

function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [data.balance, data.data?.balance, data.data?.amount, data.account?.balance, data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance, data.data?.balance_amount, data.result?.balance];
  for (const c of cand) { const n = Number(c); if (Number.isFinite(n) && n >= 0) return n; }
  if (Array.isArray(data.data)) for (const a of data.data) { const n = Number(a?.balance); if (Number.isFinite(n)) return n; }
  if (Array.isArray(data.accounts)) {
    for (const a of data.accounts) {
      if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) {
        const n = Number(a.balance); if (Number.isFinite(n)) return n;
      }
    }
    const n = Number(data.accounts[0]?.balance); if (Number.isFinite(n)) return n;
  }
  return null;
}
async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) { deriv.lastBalanceError = 'Missing DERIV_ACCOUNT_ID or DERIV_TOKEN'; return null; }
  const urls = [`${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`, `${DERIV_REST_BASE}/trading/v1/options/accounts`];
  let lastErr = null;
  for (const url of urls) {
    try {
      const res = await fetch(url, { headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': DERIV_APP_ID, 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(8000) });
      const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
      if (!res.ok) { lastErr = `HTTP ${res.status}: ${text.slice(0, 200)}`; continue; }
      const bal = extractDerivBalance(data);
      if (bal !== null) {
        deriv.balance = bal; deriv.lastBalanceError = null; deriv.lastBalanceAt = Date.now();
        const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency;
        if (cur) deriv.currency = cur;
        return bal;
      }
      lastErr = 'HTTP 200 but no balance field';
    } catch (e) { lastErr = e.message; }
  }
  deriv.lastBalanceError = lastErr || 'Unknown balance fetch error';
  log(`DERIV BALANCE ERROR: ${deriv.lastBalanceError}`);
  return null;
}
async function derivGetTradeWsUrlViaOtp() {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env for OTP');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env for OTP');
  if (!DERIV_APP_ID) throw new Error('Missing DERIV_APP_ID env for OTP');
  const otpUrl = `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}/otp`;
  log(`OTP REQUEST: POST ${otpUrl} | Account=${DERIV_ACCOUNT_ID}`);
  const res = await fetch(otpUrl, {
    method: 'POST',
    headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': String(DERIV_APP_ID).trim(), 'Content-Type': 'application/json' },
    body: JSON.stringify({}), signal: AbortSignal.timeout(15000),
  });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
  log(`OTP RESP: HTTP ${res.status} | Body: ${text.slice(0, 800)}`);
  if (!res.ok) {
    const code = data?.errors?.[0]?.code || data?.error?.code || '';
    const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300);
    throw new Error(`OTP HTTP ${res.status} ${code}: ${msg}`);
  }
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  if (!wsUrl) throw new Error(`OTP returned no WS URL: ${text.slice(0, 300)}`);
  return { wsUrl, otpToken: data?.otp || data?.data?.otp || data?.token || null, raw: data };
}

let derivTradeWs = null; let derivTradeWsAuthorized = false; let derivTradeWsAppId = null;
let derivTradeReqId = 1000; const derivTradePending = new Map();
function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    const reqId = ++derivTradeReqId;
    const timer = setTimeout(() => {
      if (derivTradePending.has(reqId)) { derivTradePending.delete(reqId); reject(new Error(`WS trade timeout req_id ${reqId}`)); }
    }, 15000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try { derivTradeWs.send(JSON.stringify({ ...obj, req_id: reqId })); }
    catch (e) { clearTimeout(timer); derivTradePending.delete(reqId); reject(e); }
  });
}
function closeTradeWs(reason) {
  log(`WS Trade close: ${reason}`);
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} }
  derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsAppId = null;
  for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); }
  derivTradePending.clear();
}
function applyDerivRealPoc(poc) {
  if (!poc) return;
  if (deriv.inTrade && Number(poc.contract_id) !== Number(deriv.currentContractId)) return;
  const profit = Number(poc.profit);
  if (Number.isFinite(profit)) {
    deriv.derivRealPnl = Number(profit.toFixed(4)); deriv.derivRealPnlAt = Date.now(); deriv.livePnl = deriv.derivRealPnl;
    if (profit > deriv.peakPnl) deriv.peakPnl = profit;
    if (profit > (deriv.tradePeakPnl || 0)) deriv.tradePeakPnl = profit;
    if (profit < (deriv.tradeLowestPnl ?? 0)) deriv.tradeLowestPnl = profit;
    deriv.tradeFallFromPeak = Number(((deriv.tradePeakPnl || 0) - profit).toFixed(4));
  }
  const cur = Number(poc.current_price ?? poc.current_spot ?? poc.spot);
  if (Number.isFinite(cur) && cur > 0) {
    deriv.lastTradePrice = cur;
    if (deriv.tradePeakPrice === null || cur > deriv.tradePeakPrice) deriv.tradePeakPrice = cur;
    if (deriv.tradeLowPrice === null || cur < deriv.tradeLowPrice) deriv.tradeLowPrice = cur;
  }
  const entrySpot = Number(poc.entry_spot ?? poc.entry_tick);
  if (Number.isFinite(entrySpot) && entrySpot > 0 && !deriv.derivEntrySpot) {
    deriv.derivEntrySpot = entrySpot;
    if (!deriv.entryPrice || Math.abs(deriv.entryPrice - entrySpot) > 0.001) {
      log(`REAL ENTRY FIX: Tick ${deriv.entryPrice} -> Deriv entry_spot ${entrySpot}`);
      deriv.entryPrice = entrySpot;
    }
  }
}
async function connectDerivTradeWsViaUrl(wsUrl, appIdLabel) {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const isOtpUrl = wsUrl.includes('otp=');
  log(`Trying Trade WS: ${wsUrl.split('?')[0]}?otp=**** | AppID=${appIdLabel}`);
  derivTradeWsAppId = String(appIdLabel); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { reject(e); return; }
    derivTradeWs = ws;
    const timeout = setTimeout(() => reject(new Error('Trade WS connect timeout')), 15000);
    ws.on('open', async () => {
      if (isOtpUrl) { derivTradeWsAuthorized = true; deriv.loginid = DERIV_ACCOUNT_ID; clearTimeout(timeout); resolve(ws); return; }
      try {
        const auth = await derivTradeWsSend({ authorize: DERIV_TOKEN });
        if (auth.error) { clearTimeout(timeout); reject(new Error(`Authorize failed: ${auth.error.code} - ${auth.error.message}`)); return; }
        derivTradeWsAuthorized = true; deriv.loginid = auth.authorize?.loginid || deriv.loginid;
        clearTimeout(timeout); resolve(ws);
      } catch (e) { clearTimeout(timeout); reject(e); }
    });
    ws.on('message', (data) => {
      let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
      if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
      if (msg.msg_type === 'proposal_open_contract' && msg.proposal_open_contract) {
        const poc = msg.proposal_open_contract; const pocId = Number(poc.contract_id);
        if (deriv.inTrade && pocId === Number(deriv.currentContractId)) applyDerivRealPoc(poc);
        const isSold = poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold';
        if (isSold && deriv.inTrade && pocId === Number(deriv.currentContractId)) {
          deriv.serverClosedInfo = {
            contractId: pocId,
            profit: Number.isFinite(Number(poc.profit)) ? Number(poc.profit) : null,
            sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null,
            at: Date.now(),
          };
          log(`SERVER-CLOSED DETECTED: Contract ${pocId} profit $${deriv.serverClosedInfo.profit}`);
        }
        if (msg.req_id && derivTradePending.has(msg.req_id)) {
          const p = derivTradePending.get(msg.req_id); derivTradePending.delete(msg.req_id);
          clearTimeout(p.timer); p.resolve(msg);
        }
        return;
      }
      if (msg.req_id && derivTradePending.has(msg.req_id)) {
        const p = derivTradePending.get(msg.req_id); derivTradePending.delete(msg.req_id);
        clearTimeout(p.timer); p.resolve(msg); return;
      }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code) => {
      log(`Trade WS closed code:${code}`);
      derivTradeWs = null; derivTradeWsAuthorized = false;
      for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); }
      derivTradePending.clear();
    });
    ws.on('error', (err) => log(`Trade WS error: ${err.message}`));
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try {
    const { wsUrl } = await derivGetTradeWsUrlViaOtp();
    return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID));
  } catch (otpErr) {
    log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`);
    return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID);
  }
}
async function derivWsProposalBuyMult(contractType, tickPrice) {
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') throw new Error(`MULT ONLY: Invalid ${contractType}`);
  log(`--- WS PROPOSAL->BUY MULT ONLY | ${contractType} | ${getSymbol()} @ ${tickPrice} ---`);
  await connectDerivTradeWs();
  const stakeForMult = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  const proposalRes = await derivTradeWsSend({
    proposal: 1, amount: stakeForMult, basis: 'stake', contract_type: contractType,
    currency: deriv.currency || 'USD', underlying_symbol: getSymbol(), multiplier: DERIV_DEFAULTS.MULTIPLIER,
  });
  if (proposalRes.error) throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  const proposalId = proposalRes.proposal?.id;
  if (!proposalId) throw new Error('Proposal failed: no proposal id');
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: stakeForMult });
  if (buyRes.error) throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId;
  if (!contractId) throw new Error('Buy failed: no contract_id');
  log(`WS Buy OK: Contract ${contractId} | ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} Stake $${stakeForMult}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8888 })); } catch {}
  return { contractId: Number(contractId), buyData: buyRes.buy, stake: stakeForMult };
}
async function derivWsSell(contractId) {
  if (!contractId) return null;
  const intId = Number(contractId);
  if (!Number.isInteger(intId)) return null;
  try {
    await connectDerivTradeWs();
    const sellRes = await derivTradeWsSend({ sell: intId, price: 0 });
    if (sellRes.error) {
      if (sellRes.error.code === 'ContractNotFound') return { __alreadyClosed: true };
      return null;
    }
    return sellRes.sell || sellRes;
  } catch (e) { log(`WS Sell FAILED: ${e.message}`); closeTradeWs('sell attempt failed'); return null; }
}
async function derivFetchOpenContractIds() {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ portfolio: 1 });
    if (res?.error) return null;
    const contracts = res?.portfolio?.contracts || res?.portfolio || [];
    const ids = [];
    if (Array.isArray(contracts)) for (const c of contracts) {
      const id = c?.contract_id || c?.id;
      if (id && Number.isInteger(Number(id))) ids.push(Number(id));
    }
    return ids;
  } catch { return null; }
}
function calcLivePnl(currentPrice) {
  if (!deriv.entryPrice || !deriv.currentType) return 0;
  const entry = Number(deriv.entryPrice);
  const stake = Number(deriv.currentStake || DERIV_DEFAULTS.STAKE);
  const mult = Number(DERIV_DEFAULTS.MULTIPLIER);
  let pnl = deriv.currentType === 'MULTUP'
    ? stake * mult * ((currentPrice - entry) / entry)
    : stake * mult * ((entry - currentPrice) / entry);
  if (pnl < -stake) pnl = -stake;
  return Number(pnl.toFixed(4));
}
function getLivePnl(currentPrice) {
  if (deriv.derivRealPnl !== null && deriv.derivRealPnlAt && (Date.now() - deriv.derivRealPnlAt) < 3000
    && Number.isFinite(Number(deriv.derivRealPnl))) return Number(Number(deriv.derivRealPnl).toFixed(4));
  return calcLivePnl(currentPrice);
}
function derivClearAfterTrade() {
  clearHistory();
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) deriv.cooldownUntil = waitUntil;
  log('Cleared tick history after trade - waiting 20s before scanning again');
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const contractId = deriv.currentContractId;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
  deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4));
  deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; }
  else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = {
    peakPnl: deriv.tradePeakPnl ?? deriv.peakPnl, fallFromPeak: deriv.tradeFallFromPeak,
    lowestPnl: deriv.tradeLowestPnl ?? 0, steps: [...(deriv.tradeStepHistory || [])],
    ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice,
  };
  deriv.lastResult = {
    type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId),
    balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString(),
  };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Daily $${deriv.dailyPnl} | Session $${deriv.sessionPnl}`);
  log(`TRADE MOVEMENT: High ${deriv.tradePeakPrice} | Low ${deriv.tradeLowPrice} | Ticks ${deriv.tradeTickCount || 0} | Time ${durSec}s | Lowest $${deriv.tradeLowestPnl || 0} | Peak $${deriv.tradePeakPnl || 0} | Fell $${deriv.tradeFallFromPeak || 0} | Steps: ${(deriv.tradeStepHistory || []).map((s) => '$' + s.toFixed(2)).join(' -> ') || 'none'}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) {
    deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
    log('3 losses in a row - PAUSED 15m');
  }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log('Session profit hit - PAUSED until next session'); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log('Session loss hit - PAUSED until next session'); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log('Daily profit hit - STOPPED for today'); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log('Daily loss hit - STOPPED for today'); }
  clearTradeFields();
  derivClosing = false;
  await deps.saveDerivToDb();
}
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade || derivClosing) return;
  derivClosing = true;
  const contractId = deriv.currentContractId;
  const balanceBefore = await derivFetchBalance();
  log(`Closing ${deriv.currentType} Contract ${contractId} | ${exitReason} | Entry ${deriv.entryPrice} -> Exit ${exitPrice}`);
  const settleAlready = async (suffix) => {
    const pnl = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl)))
      ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl, exitReason: exitReason + suffix, exitPrice, dbTradeId, balanceBefore, balanceAfter });
  };
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(contractId)) {
    const serverPnl = Number.isFinite(Number(deriv.serverClosedInfo.profit))
      ? Number(Number(deriv.serverClosedInfo.profit).toFixed(4)) : getLivePnl(exitPrice);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: serverPnl, exitReason: exitReason + '_SERVER_CLOSED', exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  try {
    const openIds = await derivFetchOpenContractIds();
    if (openIds !== null && !openIds.includes(Number(contractId))) { await settleAlready('_ALREADY_CLOSED_BY_DERIV'); return; }
  } catch {}
  const sellData = await derivWsSell(contractId);
  if (sellData && sellData.__alreadyClosed) { await settleAlready('_ALREADY_CLOSED_BY_DERIV'); return; }
  if (!sellData) {
    deriv.closeRetryCount = (deriv.closeRetryCount || 0) + 1;
    if (deriv.closeRetryCount >= 2) {
      const pnlForce = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl)))
        ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await derivSettleTrade({ pnl: pnlForce, exitReason: exitReason + '_FORCE_CLEARED_AFTER_RETRY', exitPrice, dbTradeId, balanceBefore, balanceAfter: deriv.balance });
      return;
    }
    derivClosing = false;
    setTimeout(async () => {
      if (deriv.inTrade && deriv.currentContractId === contractId) {
        await derivCloseTrade(exitReason + '_RETRY', deriv.lastPrice || exitPrice, dbTradeId);
      }
    }, 5000);
    return;
  }
  deriv.closeRetryCount = 0;
  await new Promise((r) => setTimeout(r, 800));
  const balanceAfter = await derivFetchBalance();
  let pnl;
  if (sellData.sold_for !== undefined && sellData.sold_for !== null && Number.isFinite(Number(sellData.sold_for))) {
    pnl = Number((Number(sellData.sold_for) - Number(deriv.currentStake || DERIV_DEFAULTS.STAKE)).toFixed(4));
  } else if (sellData.profit !== undefined && sellData.profit !== null && Number.isFinite(Number(sellData.profit))) {
    pnl = Number(Number(sellData.profit).toFixed(4));
  } else pnl = getLivePnl(exitPrice);
  if (!Number.isFinite(pnl)) pnl = getLivePnl(exitPrice);
  await derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter });
}
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice || derivClosing) return;
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(deriv.currentContractId)) {
    await derivCloseTrade('SERVER_CLOSED', currentPrice, deriv._dbTradeId); return;
  }
  const livePnl = getLivePnl(currentPrice);
  deriv.livePnl = livePnl;
  if (livePnl > deriv.peakPnl) deriv.peakPnl = livePnl;
  deriv.tradeTickCount = (deriv.tradeTickCount || 0) + 1;
  if (deriv.tradePeakPrice === null || currentPrice > deriv.tradePeakPrice) deriv.tradePeakPrice = currentPrice;
  if (deriv.tradeLowPrice === null || currentPrice < deriv.tradeLowPrice) deriv.tradeLowPrice = currentPrice;
  if (livePnl > (deriv.tradePeakPnl || 0)) deriv.tradePeakPnl = livePnl;
  if (livePnl < (deriv.tradeLowestPnl ?? 0)) deriv.tradeLowestPnl = livePnl;
  deriv.tradeFallFromPeak = Number(((deriv.tradePeakPnl || 0) - livePnl).toFixed(4));
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) {
    log(`STOP LOSS hit: Live $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Closing ${deriv.currentType}`);
    await derivCloseTrade('STOP_LOSS', currentPrice, deriv._dbTradeId); return;
  }
  if (deriv.peakPnl >= DERIV_DEFAULTS.LOCK_AT) {
    const step = DERIV_DEFAULTS.LOCK_STEP; const buffer = DERIV_DEFAULTS.LOCK_BUFFER;
    const newLock = Number((Math.floor((deriv.peakPnl + 1e-9) / step) * step - buffer).toFixed(4));
    if (deriv.stepLockLevel === null || newLock > deriv.stepLockLevel) {
      deriv.stepLockLevel = newLock; deriv.lockArmed = true;
      if (!deriv.tradeStepHistory.includes(newLock)) deriv.tradeStepHistory.push(newLock);
      log(`STEP LOCK UPDATED: Peak $${deriv.peakPnl} -> Lock $${deriv.stepLockLevel}`);
    }
    if (livePnl <= deriv.stepLockLevel) {
      log(`STEP LOCK hit: Peak $${deriv.peakPnl} -> Live $${livePnl} <= Lock $${deriv.stepLockLevel}`);
      await derivCloseTrade(`STEP_LOCK_${deriv.stepLockLevel.toFixed(2)}`, currentPrice, deriv._dbTradeId); return;
    }
  }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice, entryKind = 'UNKNOWN') {
  if (deriv.inTrade || derivClosing) return;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') return;
  clearTradeFields();
  deriv.inTrade = true; deriv.currentType = contractType; deriv.tradeStartedAt = Date.now();
  deriv.tradeReason = contractType; deriv.tradeMode = 'MULT_WS';
  deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.lastEntryKind = entryKind;
  deriv.currentStake = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    log(`${contractType} x100 | ${entryKind} | Stake $${deriv.currentStake} | R_100 @ ${tickPrice} | Stop -$${DERIV_DEFAULTS.STOP_LOSS} | Lock $${DERIV_DEFAULTS.LOCK_AT}/${DERIV_DEFAULTS.LOCK_STEP}/${DERIV_DEFAULTS.LOCK_BUFFER} | Bal ${balanceBefore ?? 'unknown'}`);
    const bought = await derivWsProposalBuyMult(contractType, tickPrice);
    deriv.currentContractId = bought.contractId;
    let realEntry = tickPrice;
    try {
      const pocRes = await derivTradeWsSend({ proposal_open_contract: 1, contract_id: Number(bought.contractId), subscribe: 1 });
      const poc = pocRes?.proposal_open_contract;
      if (poc) {
        applyDerivRealPoc({ ...poc, contract_id: Number(bought.contractId) });
        const spot = Number(poc.entry_spot ?? poc.entry_tick);
        if (Number.isFinite(spot) && spot > 0) realEntry = spot;
        const p0 = Number(poc.profit);
        if (Number.isFinite(p0)) { deriv.derivRealPnl = Number(p0.toFixed(4)); deriv.derivRealPnlAt = Date.now(); deriv.livePnl = deriv.derivRealPnl; }
      }
    } catch {}
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry; deriv.lastTradePrice = realEntry;
    deriv.currentStake = bought.stake || deriv.currentStake;
    deriv.tradePeakPrice = realEntry; deriv.tradeLowPrice = realEntry;
    deriv.tradesToday += 1;
    deriv._dbTradeId = await deps.insertDerivTrade({
      tradeNumber: deriv.tradesToday, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr,
      symbol: getSymbol(), type: contractType, stake: deriv.currentStake,
      entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED',
      contractId: String(deriv.currentContractId), closedAt: new Date().toISOString(),
    });
    log(`Bought ${contractType} Contract ${deriv.currentContractId} | Tick ${tickPrice} | REAL Entry ${realEntry} | ${entryKind}`);
    await deps.saveDerivToDb();
  } catch (e) {
    log(`Trade fail MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} - NO FALLBACK: ${e.message}`);
    clearTradeFields();
    deriv.cooldownUntil = Date.now() + 30 * 1000;
    await deps.saveDerivToDb();
  }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now();
  deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  updateEMA20(price);
  const { dateStr } = deps.getLagosTimeInfo();
  if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) await freshStartOnDeploy();
  resetSessionIfNeeded();
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) return;
  if (deriv.inTrade) { await checkMultipliersExit(price); return; }
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) {
    deriv.cooldownUntil = null; deriv.consecutiveLosses = 0; await deps.saveDerivToDb();
  }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (deriv.dailyStoppedReason) return;
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return;
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return;
  if (deriv.sessionStoppedReason) {
    deriv.lastSignal = `Session ${deriv.sessionEndsAt} PAUSED: ${deriv.sessionStoppedReason} Session PnL $${deriv.sessionPnl}`;
    return;
  }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) return;
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) return;
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) return;
  if (deriv.priceHistory.length < 41 || !Array.isArray(deriv.emaHistory) || deriv.emaHistory.length <= DERIV_DEFAULTS.EMA_SLOPE_TICKS) {
    deriv.lastSignal = `Building history: ${deriv.priceHistory.length}/41 ticks EMAHist ${deriv.emaHistory?.length || 0}/21`;
    return;
  }
  // 1. VOLATILITY GATE - R_100: 0.06%
  const volPct = getVolatilityPct();
  if (volPct === null || volPct < DERIV_DEFAULTS.VOLATILITY_MIN_PCT) {
    deriv.lastSignal = `VOL GATE BLOCKED: Vol ${volPct !== null ? volPct.toFixed(4) + '%' : '-'} < ${DERIV_DEFAULTS.VOLATILITY_MIN_PCT}%`;
    return;
  }
  // 2. EMA DISTANCE - R_100: 0.05%
  const ema = deriv.ema20;
  if (ema === null || ema === undefined) { deriv.lastSignal = 'EMA20 building'; return; }
  const distPct = ((price - ema) / ema) * 100;
  const aboveFar = distPct >= DERIV_DEFAULTS.SNAPBACK_DIST_PCT;
  const belowFar = distPct <= -DERIV_DEFAULTS.SNAPBACK_DIST_PCT;
  // 3. EMA SLOPE - R_100: 0.10% over 20 ticks
  if (deriv.emaSlope === null || deriv.emaSlope === undefined) { deriv.lastSignal = 'EMA SLOPE building'; return; }
  const emaSlopePct = (deriv.emaSlope / ema) * 100;
  const slopeUpSteep = emaSlopePct > DERIV_DEFAULTS.EMA_SLOPE_MAX_PCT;
  const slopeDownSteep = emaSlopePct < -DERIV_DEFAULTS.EMA_SLOPE_MAX_PCT;
  // 4. JUMP 0.04% in 5 ticks + TICK BACK 0.01%
  const h7 = deriv.priceHistory.slice(-7);
  const prevPrice = h7[h7.length - 2];
  const jumpStart = h7[0];
  const jumpUpPct = ((prevPrice - jumpStart) / jumpStart) * 100;
  const jumpDownPct = ((jumpStart - prevPrice) / jumpStart) * 100;
  const tickBackDownPct = ((prevPrice - price) / prevPrice) * 100;
  const tickBackUpPct = ((price - prevPrice) / prevPrice) * 100;
  const snapDown = aboveFar && !slopeUpSteep
    && jumpUpPct >= DERIV_DEFAULTS.SNAPBACK_JUMP_MIN_PCT
    && tickBackDownPct >= DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN_PCT;
  const snapUp = belowFar && !slopeDownSteep
    && jumpDownPct >= DERIV_DEFAULTS.SNAPBACK_JUMP_MIN_PCT
    && tickBackUpPct >= DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN_PCT;
  if (snapDown) {
    deriv.lastSignal = `SNAPBACK_DOWN R_100 | ${h7.map((p) => p.toFixed(2)).join(' -> ')} | Vol ${volPct.toFixed(4)}% | Dist ${distPct.toFixed(4)}% | Slope ${emaSlopePct.toFixed(4)}% FLAT | JumpUp ${jumpUpPct.toFixed(4)}% | TickBackDown ${tickBackDownPct.toFixed(4)}% -> MULTDOWN`;
    await derivPlaceTrade('MULTDOWN', price, 'SNAPBACK_DOWN'); return;
  }
  if (snapUp) {
    deriv.lastSignal = `SNAPBACK_UP R_100 | ${h7.map((p) => p.toFixed(2)).join(' -> ')} | Vol ${volPct.toFixed(4)}% | Dist ${distPct.toFixed(4)}% | Slope ${emaSlopePct.toFixed(4)}% FLAT | JumpDown ${jumpDownPct.toFixed(4)}% | TickBackUp ${tickBackUpPct.toFixed(4)}% -> MULTUP`;
    await derivPlaceTrade('MULTUP', price, 'SNAPBACK_UP'); return;
  }
  deriv.lastSignal = `WAIT SNAPBACK R_100 | Price ${price.toFixed(2)} EMA20 ${ema.toFixed(2)} Dist ${distPct.toFixed(4)}% need ${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% | Slope ${emaSlopePct.toFixed(4)}% max ${DERIV_DEFAULTS.EMA_SLOPE_MAX_PCT}% ${slopeUpSteep ? 'STEEP UP BLOCK DOWN' : slopeDownSteep ? 'STEEP DOWN BLOCK UP' : 'FLAT OK'} | Vol ${volPct.toFixed(4)}% | JumpUp ${jumpUpPct.toFixed(4)}% JumpDown ${jumpDownPct.toFixed(4)}% need ${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN_PCT}% | TickBackDown ${tickBackDownPct.toFixed(4)}% TickBackUp ${tickBackUpPct.toFixed(4)}% need ${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN_PCT}%`;
}