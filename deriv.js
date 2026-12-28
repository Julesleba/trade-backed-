// ==========================================
// deriv.js - V17-ACCU5 - Volatility 100 (1s) Accumulators - 1HZ100V
// 1. SYMBOL: Volatility 100 (1s) Index (1HZ100V)
// 2. ENTRY: ACCU only, no direction, no EMA, no volatility, no breakout
// 3. SIZE: Stake $1, Growth Rate 5% (0.05)
// 4. TAKE PROFIT: $0.10 server limit_order. 1 x 1.05^2 = $1.1025, closes after 2 ticks
// 5. KNOCKOUT: Barrier touch = lose full $1 stake. No stop loss possible
// 6. WAIT: 20s after every trade before next entry
// Config: Stake $1, Growth 5%, TP $0.10, Daily +$1.00 / -$1.00, Session +$0.50 / -$1.00, 3 losses = 15m pause
// UNTOUCHED SYSTEM: OTP WS Proposal->Buy, sell=int, REAL PnL from POC, REAL Entry Spot,
// tradeLowestPnl + FULL movement saved, Fresh Start KEEPS records, CLEAR DAILY LIMIT 1234,
// SERVER-CLOSED + NO INFINITE RETRY, PORTFOLIO NULL FIX, Balance Fix, sold_for fix
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
function maskToken(t) { const s = String(t || ''); if (s.length <= 8) return 'pat_****'; return `pat_****${s.slice(-4)}`; }

export const DERIV_DEFAULTS = {
  SYMBOL: '1HZ100V',
  FALLBACK_SYMBOL: '1HZ100V',
  STAKE: Math.max(Number(process.env.DERIV_STAKE || 1.00), 1.00),
  MULTIPLIER: 1,
  GROWTH_RATE: 0.05,
  TAKE_PROFIT: 0.10,
  STREAK: 3,
  EMA_PERIOD: 20,
  VOLATILITY_TICKS: 15,
  VOLATILITY_MIN_PCT: Number(process.env.DERIV_VOL_MIN_PCT || 0.06),
  BREAKOUT_LOOKBACK: 10,
  POST_TRADE_WAIT_MS: 20000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 1.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 1.00),
  SESSION_LOSS: 1.00,
  SESSION_PROFIT: 0.50,
  STOP_LOSS: 1.00,
  LOCK_AT: 0.10,
  LOCK_ARM_ABOVE: 0.10,
  LOCK_STEP: 0.01,
  LOCK_BUFFER: 0.005,
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};
// ---- V17-ACCU5 - LIVE RISK CONFIG - Admin buttons change these, defaults above ----
export function getDerivRisk() {
  return { stake: DERIV_DEFAULTS.STAKE, multiplier: DERIV_DEFAULTS.MULTIPLIER, growthRate: DERIV_DEFAULTS.GROWTH_RATE, takeProfit: DERIV_DEFAULTS.TAKE_PROFIT, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, dailyProfit: DERIV_DEFAULTS.DAILY_PROFIT, dailyLoss: DERIV_DEFAULTS.DAILY_LOSS };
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
    DERIV_DEFAULTS.LOCK_AT = Number(v.toFixed(4)); DERIV_DEFAULTS.LOCK_ARM_ABOVE = Number(v.toFixed(4)); DERIV_DEFAULTS.TAKE_PROFIT = Number(v.toFixed(4));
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
  log(`ADMIN RISK UPDATED: Take Profit $${prev.takeProfit} -> $${DERIV_DEFAULTS.TAKE_PROFIT} | Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% | Applies to NEXT trades, open trade keeps old TP`);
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
  lastPrice: null, priceHistory: [], referencePrice: null, ema20: null, inTrade: false, currentContractId: null,
  currentType: null, currentStake: DERIV_DEFAULTS.STAKE, tradesToday: 0, winsToday: 0, lossesToday: 0,
  consecutiveLosses: 0, dailyPnl: 0, currentDate: '', cooldownUntil: null, cooldownReason: null, lastResult: null, lastTickAt: null,
  lastSignal: null, lastPollAt: null, lastPollError: null, pollCount: 0, dailyStoppedReason: null,
  sessionId: '', sessionPnl: 0, sessionTrades: 0, sessionWins: 0, sessionLosses: 0, sessionStoppedReason: null,
  sessionEndsAt: null, entryPrice: null, livePnl: 0, peakPnl: 0, adverseCount: 0, lastTradePrice: null,
  tradeStartedAt: null, tradeReason: null, tradeMode: null, tradeRisk: null,
  lastBalanceError: null, lastBalanceAt: null,
  lockArmed: false, stepLockLevel: null, serverClosedInfo: null, closeRetryCount: 0,
  tradePeakPrice: null, tradeLowPrice: null, tradeTickCount: 0,
  tradePeakPnl: 0, tradeFallFromPeak: 0, tradeStepHistory: [],
  tradeLowestPnl: 0, derivRealPnl: null, derivRealPnlAt: null, derivEntrySpot: null, derivExitSpot: null,
  ema20Value: null, volatilityPct: null, lastEntryKind: null,
};
let derivClosing = false;
let bootFreshDone = false;
let bootFreshPromise = null;
export function setDerivState(next) {
  if (next.risk) { delete next.risk; }
  deriv = { ...deriv, ...next };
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
    const rest = prices.slice(DERIV_DEFAULTS.EMA_PERIOD);
    for (const p of rest) ema = p * k + ema * (1 - k);
    return Number(ema.toFixed(4));
  }
  const last = prices[prices.length - 1];
  return Number((last * k + ema * (1 - k)).toFixed(4));
}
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
    const old = deriv.sessionId;
    deriv.sessionId = info.sessionId; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = info.sessionLabel;
    if (old) log(`New session ${info.sessionLabel} Lagos started. Session PnL reset. Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
    else deriv.sessionEndsAt = info.sessionLabel;
  }
}
function clearTradeState() {
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null; deriv.tradeRisk = null;
}
export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) clearTradeState();
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv ACCU reset. Stake: $${DERIV_DEFAULTS.STAKE} Growth: ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP: $${DERIV_DEFAULTS.TAKE_PROFIT} | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code entered`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  if (!deriv.inTrade) clearTradeState();
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Code 1234 accepted | Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET to $0 | Journal KEPT | Ready ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${DERIV_DEFAULTS.TAKE_PROFIT} Stake $${DERIV_DEFAULTS.STAKE}`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
  log(`V17-ACCU5 FRESH START ON DEPLOY: Closing ALL open trades, KEEPING records (no wipe) - starting NOW`);
  try {
    const openIdsRaw = await derivFetchOpenContractIds();
    const openIds = openIdsRaw || [];
    log(`V17-ACCU5 FRESH START: Found ${openIds.length} open contract(s) in Deriv portfolio: ${openIds.join(', ') || 'none'}`);
    for (const id of openIds) {
      const balBefore = await derivFetchBalance();
      const sold = await derivWsSell(id);
      await new Promise((r) => setTimeout(r, 4000));
      const balAfter = await derivFetchBalance();
      const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
      log(`V17-ACCU5 FRESH START: Closed orphan contract ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted in today's PnL)`);
    }
  } catch (e) { log(`V17-ACCU5 FRESH START: Close-all failed (non-fatal): ${e.message}`); }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
  clearTradeState();
  derivClosing = false; deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
  log(`V17-ACCU5 FRESH START DONE: KEPT records - Daily PnL $${prevDaily} Trades ${prevTrades} NOT wiped. Session ${deriv.sessionEndsAt} | Ready ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${DERIV_DEFAULTS.TAKE_PROFIT} Stake $${DERIV_DEFAULTS.STAKE} | Symbol ${getSymbol()} Volatility 100 (1s)`);
  try { await deps.saveDerivToDb(); } catch {}
  bootFreshDone = true;
  })();
  return bootFreshPromise;
}
let derivPublicWs = null; let derivPublicReconnect = null; let publicSymbolDiscovered = false;
export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL} (no auth, no AppID)`);
  try { derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL); } catch (e) { log('Public WS create fail: ' + e.message); schedulePublicReconnect(); return; }
  derivPublicWs.on('open', () => {
    resolvedSymbol = '1HZ100V'; publicSymbolDiscovered = true;
    log(`Public WS open - subscribing Volatility 100 (1s) 1HZ100V directly, NO discovery, NO fallback`);
    try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch (e) { log('Subscribe fail: ' + e.message); }
    if (derivPublicWs._keepalive) clearInterval(derivPublicWs._keepalive);
    derivPublicWs._keepalive = setInterval(() => { try { if (derivPublicWs && derivPublicWs.readyState === WebSocket.OPEN) { derivPublicWs.send(JSON.stringify({ ping: 1, req_id: 999 })); try { derivPublicWs.ping(); } catch {} } } catch {} }, 25000);
  });
  derivPublicWs.on('message', async (data) => {
    let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || getSymbol(); if (sym !== getSymbol()) return;
      const price = Number(msg.tick.quote); if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1; deriv.lastPollAt = Date.now(); deriv.lastPollError = null; deriv.connected = true; await onDerivPrice(price);
    }
    if (msg.error) log(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
  });
  derivPublicWs.on('close', (code, reason) => {
    if (derivPublicWs && derivPublicWs._keepalive) { clearInterval(derivPublicWs._keepalive); derivPublicWs._keepalive = null; }
    deriv.connected = false; derivPublicWs = null; publicSymbolDiscovered = false; log(`Public WS closed code:${code} - reconnect in 10s`); schedulePublicReconnect(10000);
  });
  derivPublicWs.on('error', (err) => { log(`Public WS error: ${err.message}`); });
}
function schedulePublicReconnect(delay = 10000) { if (derivPublicReconnect) return; derivPublicReconnect = setTimeout(() => { derivPublicReconnect = null; derivPublicWs = null; connectDerivPublic(); }, delay); }
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [data.balance, data.data?.balance, data.data?.amount, data.account?.balance, data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance, data.data?.balance_amount, data.result?.balance];
  for (const c of cand) { const n = Number(c); if (Number.isFinite(n) && n >= 0) return n; }
  if (Array.isArray(data.data)) { for (const a of data.data) { const n = Number(a?.balance); if (Number.isFinite(n)) return n; } }
  if (Array.isArray(data.accounts)) { for (const a of data.accounts) { if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) { const n = Number(a.balance); if (Number.isFinite(n)) return n; } const n = Number(data.accounts[0]?.balance); if (Number.isFinite(n)) return n; } }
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
      if (bal !== null) { deriv.balance = bal; deriv.lastBalanceError = null; deriv.lastBalanceAt = Date.now(); const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency; if (cur) deriv.currency = cur; return bal; }
      lastErr = `HTTP 200 but no balance field`;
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
  const otpAppId = String(DERIV_APP_ID).trim();
  log(`OTP REQUEST: POST ${otpUrl} | Account=${DERIV_ACCOUNT_ID}`);
  const res = await fetch(otpUrl, { method: 'POST', headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': otpAppId, 'Content-Type': 'application/json' }, body: JSON.stringify({}), signal: AbortSignal.timeout(15000) });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch { data = {}; }
  log(`OTP RESP: HTTP ${res.status} | Body: ${text.slice(0, 800)}`);
  if (!res.ok) { const code = data?.errors?.[0]?.code || data?.error?.code || ''; const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300); throw new Error(`OTP HTTP ${res.status} ${code}: ${msg}`); }
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  const otpToken = data?.otp || data?.data?.otp || data?.token || null;
  if (!wsUrl) throw new Error(`OTP returned no WS URL: ${text.slice(0, 300)}`);
  return { wsUrl, otpToken, raw: data };
}
let derivTradeWs = null; let derivTradeWsAuthorized = false; let derivTradeWsAppId = null; let derivTradeReqId = 1000; const derivTradePending = new Map();
function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    const reqId = ++derivTradeReqId;
    const payload = { ...obj, req_id: reqId };
    const timer = setTimeout(() => { if (derivTradePending.has(reqId)) { derivTradePending.delete(reqId); reject(new Error(`WS trade timeout req_id ${reqId}`)); } }, 15000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try { derivTradeWs.send(JSON.stringify(payload)); } catch (e) { clearTimeout(timer); derivTradePending.delete(reqId); reject(e); }
  });
}
function closeTradeWs(reason) {
  log(`WS Trade close: ${reason} | AppID was ${derivTradeWsAppId || '-'}`);
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} }
  derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsAppId = null;
  for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); }
  derivTradePending.clear();
}
function applyDerivRealPoc(poc) {
  if (!poc) return;
  const pocId = Number(poc.contract_id);
  if (deriv.inTrade && pocId !== Number(deriv.currentContractId)) return;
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
    if (!deriv.entryPrice || Math.abs(deriv.entryPrice - entrySpot) > 0.001) { log(`REAL ENTRY FIX: Tick ${deriv.entryPrice} -> Deriv entry_spot ${entrySpot}`); deriv.entryPrice = entrySpot; }
  }
  const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
  if (Number.isFinite(exitSpot) && exitSpot > 0) deriv.derivExitSpot = exitSpot;
}
async function connectDerivTradeWsViaUrl(wsUrl, appIdLabel, otpToken) {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsAppId = null; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const isOtpUrl = wsUrl.includes('otp=');
  log(`Trying Trade WS (OTP URL): ${wsUrl.split('?')[0]}?otp=**** | AppID label=${appIdLabel}`);
  derivTradeWsAppId = String(appIdLabel); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { reject(e); return; }
    derivTradeWs = ws;
    const timeout = setTimeout(() => { log(`Trade WS connect timeout AppID=${appIdLabel}`); reject(new Error('Trade WS connect timeout')); }, 15000);
    ws.on('open', async () => {
      if (isOtpUrl) { derivTradeWsAuthorized = true; deriv.loginid = DERIV_ACCOUNT_ID; clearTimeout(timeout); resolve(ws); return; }
      try {
        const auth = await derivTradeWsSend({ authorize: DERIV_TOKEN });
        if (auth.error) { clearTimeout(timeout); reject(new Error(`Authorize failed: ${auth.error.code} - ${auth.error.message}`)); return; }
        derivTradeWsAuthorized = true; deriv.loginid = auth.authorize?.loginid || deriv.loginid; clearTimeout(timeout); resolve(ws);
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
          deriv.serverClosedInfo = { contractId: pocId, profit: Number.isFinite(Number(poc.profit)) ? Number(poc.profit) : null, sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null, exitSpot: Number.isFinite(Number(poc.exit_spot ?? poc.exit_tick)) && Number(poc.exit_spot ?? poc.exit_tick) > 0 ? Number(poc.exit_spot ?? poc.exit_tick) : null, at: Date.now() };
          log(`SERVER-CLOSED DETECTED: Contract ${pocId} is_sold=1 | Deriv profit $${deriv.serverClosedInfo.profit} | TP or KNOCKOUT`);
        }
        const reqIdPoc = msg.req_id;
        if (reqIdPoc && derivTradePending.has(reqIdPoc)) { const p = derivTradePending.get(reqIdPoc); derivTradePending.delete(reqIdPoc); clearTimeout(p.timer); p.resolve(msg); }
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code, reason) => { log(`Trade WS closed AppID=${appIdLabel} code:${code}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error AppID=${appIdLabel}: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try { const { wsUrl, otpToken } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID), otpToken); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID, null); }
}
async function derivWsProposalBuyAccu(tickPrice) {
  log(`--- WS PROPOSAL->BUY ACCU ONLY | ${getSymbol()} @ ${tickPrice} | Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${DERIV_DEFAULTS.TAKE_PROFIT} ---`);
  await connectDerivTradeWs();
  const stakeForAccu = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  const tpForAccu = Number(deriv.tradeRisk?.takeProfit ?? DERIV_DEFAULTS.TAKE_PROFIT);
  const proposalPayload = { proposal: 1, amount: stakeForAccu, basis: 'stake', contract_type: 'ACCU', currency: deriv.currency || 'USD', underlying_symbol: getSymbol(), growth_rate: DERIV_DEFAULTS.GROWTH_RATE, limit_order: { take_profit: tpForAccu } };
  log(`WS Proposal SEND: amount=${stakeForAccu} contract_type=ACCU underlying_symbol=${getSymbol()} growth_rate=${DERIV_DEFAULTS.GROWTH_RATE} Deriv server TP +$${tpForAccu}`);
  const proposalRes = await derivTradeWsSend(proposalPayload);
  if (proposalRes.error) throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  const proposalId = proposalRes.proposal?.id; if (!proposalId) throw new Error(`Proposal failed: no proposal id`);
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: stakeForAccu });
  if (buyRes.error) throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId; if (!contractId) throw new Error(`Buy failed: no contract_id`);
  log(`WS Buy OK: Contract ${contractId} | ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${tpForAccu} Stake $${stakeForAccu}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8888 })); } catch {}
  return { contractId: Number(contractId), buyData: buyRes.buy, appId: String(DERIV_APP_ID), proposalId, stake: stakeForAccu };
}
async function derivWsSell(contractId) {
  if (!contractId) return null;
  const intId = Number(contractId);
  if (!Number.isInteger(intId)) return null;
  try {
    await connectDerivTradeWs();
    const sellRes = await derivTradeWsSend({ sell: intId, price: 0 });
    if (sellRes.error) {
      if (sellRes.error.code === 'ContractNotFound') return { __alreadyClosed: true, __code: 'ContractNotFound' };
      return null;
    }
    return sellRes.sell || sellRes;
  } catch (e) { log(`WS Sell FAILED: ${e.message}`); closeTradeWs(`sell attempt failed`); return null; }
}
async function derivFetchOpenContractIds() {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ portfolio: 1 });
    if (res?.error) return null;
    const contracts = res?.portfolio?.contracts || res?.portfolio || [];
    const ids = [];
    if (Array.isArray(contracts)) { for (const c of contracts) { const id = c?.contract_id || c?.id; if (id && Number.isInteger(Number(id))) ids.push(Number(id)); } }
    return ids;
  } catch (e) { return null; }
}
async function derivFetchClosedInfo(contractId) {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ proposal_open_contract: 1, contract_id: Number(contractId) });
    const poc = res?.proposal_open_contract;
    if (!poc) return null;
    const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
    return { exitSpot: Number.isFinite(exitSpot) && exitSpot > 0 ? exitSpot : null, profit: Number.isFinite(Number(poc.profit)) ? Number(Number(poc.profit).toFixed(4)) : null, sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null };
  } catch (e) { return null; }
}
function getLivePnl(currentPrice) {
  if (deriv.derivRealPnl !== null && deriv.derivRealPnlAt && (Date.now() - deriv.derivRealPnlAt) < 3000 && Number.isFinite(Number(deriv.derivRealPnl))) return Number(Number(deriv.derivRealPnl).toFixed(4));
  return Number(deriv.livePnl || 0);
}
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) { deriv.cooldownUntil = waitUntil; deriv.cooldownReason = 'WAIT20'; }
  log(`Cleared tick history after trade - waiting 20s before next ACCU`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const contractId = deriv.currentContractId;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = { peakPnl: Math.max(0, deriv.tradePeakPnl ?? deriv.peakPnl ?? 0), fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: Math.min(0, deriv.tradeLowestPnl ?? 0), steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice };
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} ${contractType} ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl}`);
  log(`TRADE MOVEMENT: Entry ${entryPrice} | High ${deriv.tradePeakPrice} | Low ${deriv.tradeLowPrice} | Exit ${exitPrice} | Ticks ${deriv.tradeTickCount || 0} | Time ${durSec}s | Lowest $${deriv.tradeLowestPnl || 0} | Peak $${deriv.tradePeakPnl || 0} | Fell $${deriv.tradeFallFromPeak || 0} | Sold by: ${exitReason} | EntryKind: ${deriv.lastEntryKind || '-'}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; deriv.cooldownReason = 'LOSS3'; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit - PAUSED until next 2h session`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit - PAUSED until next 2h session`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit - STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit - STOPPED for today`); }
  clearTradeState();
  derivClosing = false;
  await deps.saveDerivToDb();
}
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) return;
  if (derivClosing) return;
  derivClosing = true;
  const contractId = deriv.currentContractId; const contractType = deriv.currentType; const entryPrice = deriv.entryPrice;
  const balanceBefore = deriv.balance;
  log(`Closing ${contractType} Contract ${contractId} | Reason ${exitReason} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal before ${balanceBefore}`);
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(contractId)) {
    const closed = await derivFetchClosedInfo(contractId);
    const serverPnl = closed?.profit ?? (Number.isFinite(Number(deriv.serverClosedInfo.profit)) ? Number(Number(deriv.serverClosedInfo.profit).toFixed(4)) : getLivePnl(exitPrice));
    const realExit = closed?.exitSpot || deriv.serverClosedInfo.exitSpot || deriv.derivExitSpot || exitPrice;
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: serverPnl, exitReason: exitReason + '_SERVER_CLOSED', exitPrice: realExit, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  const sellData = await derivWsSell(contractId);
  if (sellData && sellData.__alreadyClosed) {
    const closed = await derivFetchClosedInfo(contractId);
    const pnlAlready = closed?.profit ?? ((deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice: closed?.exitSpot || deriv.derivExitSpot || exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  if (!sellData) {
    try {
      const openIds = await derivFetchOpenContractIds();
      if (openIds !== null && !openIds.includes(Number(contractId))) {
        const closed = await derivFetchClosedInfo(contractId);
        const pnlAlready = closed?.profit ?? ((deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice));
        const balanceAfter = await derivFetchBalance();
        await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice: closed?.exitSpot || deriv.derivExitSpot || exitPrice, dbTradeId, balanceBefore, balanceAfter });
        return;
      }
    } catch (e) {}
    deriv.closeRetryCount = (deriv.closeRetryCount || 0) + 1;
    if (deriv.closeRetryCount >= 2) {
      const pnlForce = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await derivSettleTrade({ pnl: pnlForce, exitReason: exitReason + '_FORCE_CLEARED_AFTER_RETRY', exitPrice: deriv.derivExitSpot || exitPrice, dbTradeId, balanceBefore, balanceAfter: deriv.balance });
      return;
    }
    derivClosing = false;
    setTimeout(async () => { if (deriv.inTrade && deriv.currentContractId === contractId) { await derivCloseTrade(exitReason + '_RETRY', deriv.lastPrice || exitPrice, dbTradeId); } }, 5000);
    return;
  }
  deriv.closeRetryCount = 0;
  const closed = await derivFetchClosedInfo(contractId);
  const balanceAfter = await derivFetchBalance();
  let pnl = null;
  const sellObj = sellData || {};
  if (sellObj.sold_for !== undefined && sellObj.sold_for !== null && Number.isFinite(Number(sellObj.sold_for))) pnl = Number((Number(sellObj.sold_for) - Number(deriv.currentStake || DERIV_DEFAULTS.STAKE)).toFixed(4));
  else if (closed?.profit !== null && closed?.profit !== undefined) pnl = closed.profit;
  else if (sellObj.profit !== undefined && sellObj.profit !== null && Number.isFinite(Number(sellObj.profit))) pnl = Number(Number(sellObj.profit).toFixed(4));
  else pnl = getLivePnl(exitPrice);
  if (pnl === null || !Number.isFinite(pnl)) pnl = getLivePnl(exitPrice);
  await derivSettleTrade({ pnl, exitReason, exitPrice: closed?.exitSpot || deriv.derivExitSpot || exitPrice, dbTradeId, balanceBefore, balanceAfter });
}
async function checkAccuExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) return;
  if (derivClosing) return;
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(deriv.currentContractId)) {
    await derivCloseTrade('SERVER_CLOSED_TP_OR_KNOCKOUT', currentPrice, deriv._dbTradeId);
    return;
  }
  const livePnl = getLivePnl(currentPrice); deriv.livePnl = livePnl; if (livePnl > deriv.peakPnl) deriv.peakPnl = livePnl;
  deriv.tradeTickCount = (deriv.tradeTickCount || 0) + 1;
  if (deriv.tradePeakPrice === null || currentPrice > deriv.tradePeakPrice) deriv.tradePeakPrice = currentPrice;
  if (deriv.tradeLowPrice === null || currentPrice < deriv.tradeLowPrice) deriv.tradeLowPrice = currentPrice;
  if (livePnl > (deriv.tradePeakPnl || 0)) deriv.tradePeakPnl = livePnl;
  if (livePnl < (deriv.tradeLowestPnl ?? 0)) deriv.tradeLowestPnl = livePnl;
  deriv.tradeFallFromPeak = Number(((deriv.tradePeakPnl || 0) - livePnl).toFixed(4));
  const tp = Number(deriv.tradeRisk?.takeProfit ?? DERIV_DEFAULTS.TAKE_PROFIT);
  if (livePnl >= tp) { log(`TAKE PROFIT BACKUP: Live $${livePnl} >= $${tp} | Closing ACCU now`); await derivCloseTrade(`TAKE_PROFIT_${livePnl.toFixed(4)}`, currentPrice, deriv._dbTradeId); return; }
  if (deriv.tradeStartedAt && Date.now() - deriv.tradeStartedAt > 10000) { log(`ACCU TIMEOUT 10s: TP/Knockout not detected, closing ACCU now Live $${livePnl}`); await derivCloseTrade(`ACCU_TIMEOUT_10S_${livePnl.toFixed(4)}`, currentPrice, deriv._dbTradeId); return; }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice, entryKind = 'ACCU5_TP010') {
  if (deriv.inTrade) return false;
  if (derivClosing) return false;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return false;
  deriv.inTrade = true; deriv.currentType = 'ACCU'; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = Date.now(); deriv.tradeReason = 'ACCU'; deriv.tradeMode = 'ACCU_WS'; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null; deriv.lastEntryKind = entryKind;
  deriv.tradeRisk = { takeProfit: DERIV_DEFAULTS.TAKE_PROFIT, growthRate: DERIV_DEFAULTS.GROWTH_RATE, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER };
  deriv.currentStake = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    log(`BUY ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${DERIV_DEFAULTS.TAKE_PROFIT} | EntryKind ${entryKind} | Stake $${deriv.currentStake} | ${getSymbol()} @ ${tickPrice} | Knockout -$${deriv.currentStake} | Bal before: ${balanceBefore ?? 'unknown'}`);
    const bought = await derivWsProposalBuyAccu(tickPrice);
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
    } catch (e) {}
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry; deriv.lastTradePrice = realEntry; deriv.currentContractId = bought.contractId; deriv.tradeMode = 'ACCU_WS'; deriv.currentStake = bought.stake || deriv.currentStake; deriv.tradePeakPrice = realEntry; deriv.tradeLowPrice = realEntry;
    deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: getSymbol(), type: 'ACCU', stake: deriv.currentStake, entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
    deriv._dbTradeId = dbTradeId;
    log(`Bought ACCU Contract ${deriv.currentContractId} | Tick ${tickPrice} | REAL Entry ${realEntry} | EntryKind ${entryKind} | Monitoring: Server TP +$${DERIV_DEFAULTS.TAKE_PROFIT}, Knockout -$${deriv.currentStake}`);
    await deps.saveDerivToDb();
    return true;
  } catch (e) {
    log(`Trade fail ACCU ONLY Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% TP $${DERIV_DEFAULTS.TAKE_PROFIT} - NO FALLBACK: ${e.message}`);
    clearTradeState();
    deriv.cooldownUntil = Date.now() + 30 * 1000; deriv.cooldownReason = 'WAIT20';
    await deps.saveDerivToDb();
    return false;
  }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) { await freshStartOnDeploy(); }
  resetSessionIfNeeded();
  if (deriv.inTrade) { await checkAccuExit(price); return; }
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) return;
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) { if (deriv.cooldownReason === 'LOSS3') deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; await deps.saveDerivToDb(); }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (deriv.dailyStoppedReason) return;
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return;
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return;
  if (deriv.sessionStoppedReason) { deriv.lastSignal = `Session ${deriv.sessionEndsAt} PAUSED: ${deriv.sessionStoppedReason} Session PnL $${deriv.sessionPnl} - waiting next session`; return; }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) return;
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) return;
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) return;
  deriv.lastSignal = `ACCU5_TP010 | V100(1s) ${price.toFixed(2)} | ACCU Growth ${DERIV_DEFAULTS.GROWTH_RATE * 100}% Stake $${DERIV_DEFAULTS.STAKE} | TP +$${DERIV_DEFAULTS.TAKE_PROFIT} Knockout -$${DERIV_DEFAULTS.STAKE}`;
  await derivPlaceTrade('ACCU', price, 'ACCU5_TP010');
}