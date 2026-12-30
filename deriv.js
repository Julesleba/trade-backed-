// ==========================================
// deriv.js - V17-HL-OVERLAP - Higher/Lower Overlapping Channel - stpRNG
// 1. SYMBOL: Step Index (stpRNG), price moves in fixed 0.1 steps
// 2. ENTRY: HIGHER barrier below price + LOWER barrier above price, same expiry
//    Both win if exit spot stays strictly inside tunnel. Equal barrier = that leg loses.
// 3. SIZE: Stake $0.35 per leg, $0.70 total per pair
// 4. SMART BOOK: Scan offsets/durations via proposals, score every setup:
//    insideProfit = payoutH + payoutL - 0.70
//    outsideLoss  = 0.70 - min(payoutH, payoutL)
//    breakeven    = outsideLoss / (insideProfit + outsideLoss)
//    Pick lowest breakeven with insideProfit > 0, book immediately.
//    If none has insideProfit > 0, pick best breakeven anyway and log WARNING.
// 5. EXIT: No early sell, no stop loss, no lock. Wait both legs expire, settle as ONE pair.
// 6. WAIT: 20s after every pair before next entry
// Config: Daily +$3.00 / -$2.00, Session +$0.30 / -$0.50, 3 losses = 15m pause
// UNTOUCHED: OTP WS Proposal->Buy, sell=int, REAL PnL from POC, REAL Entry Spot,
// tradeLowestPnl + FULL movement saved, Fresh Start KEEPS records, CLEAR DAILY LIMIT 1234,
// SERVER-CLOSED + NO INFINITE RETRY, PORTFOLIO NULL FIX, Balance Fix, sold_for fix
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
function maskToken(t) { const s = String(t || ''); if (s.length <= 8) return 'pat_****'; return `pat_****${s.slice(-4)}`; }

export const DERIV_DEFAULTS = {
  SYMBOL: 'stpRNG',
  FALLBACK_SYMBOL: 'stpRNG',
  STAKE: 0.35, // per leg. Total pair stake = 0.70
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 750), // legacy admin UI only, unused
  STREAK: 3,
  EMA_PERIOD: 20,
  VOLATILITY_TICKS: 15,
  VOLATILITY_MIN_PCT: Number(process.env.DERIV_VOL_MIN_PCT || 0.06),
  BREAKOUT_LOOKBACK: 10,
  POST_TRADE_WAIT_MS: 20000,
  DURATION: 5,
  DURATION_UNIT: 't',
  HL_DURATIONS: [3, 5, 10, 15, 20],
  HL_OFFSETS: [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.8, 1.0],
  HL_MIN_INSIDE_PROFIT: 0.01,
  HL_MAX_BREAKEVEN: 0.90,
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 2.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 3.00),
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
  STOP_LOSS: Number(process.env.DERIV_STOP_LOSS || 0.38), // legacy only
  LOCK_AT: Number(process.env.DERIV_LOCK_AT || 0.015), // legacy only
  LOCK_ARM_ABOVE: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_STEP: Number(process.env.DERIV_LOCK_STEP || 0.01),
  LOCK_BUFFER: Number(process.env.DERIV_LOCK_BUFFER || 0.005),
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};
// ---- LIVE RISK CONFIG - Admin buttons, kept compatible ----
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
  log(`ADMIN RISK UPDATED: Stop Loss $${prev.stopLoss} -> $${DERIV_DEFAULTS.STOP_LOSS} | Lock Profit $${prev.lockAt} -> $${DERIV_DEFAULTS.LOCK_AT} | Step $${DERIV_DEFAULTS.LOCK_STEP} | Buffer $${DERIV_DEFAULTS.LOCK_BUFFER} | HL stake fixed $0.35/leg`);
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
  currentType: null, currentStake: DERIV_DEFAULTS.STAKE * 2, tradesToday: 0, winsToday: 0, lossesToday: 0,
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
  hl: null, hlScanning: false,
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
function updateEMA20(price) {
  if (deriv.ema20 === null || deriv.ema20 === undefined) {
    if (deriv.priceHistory.length >= DERIV_DEFAULTS.EMA_PERIOD) deriv.ema20 = calcDerivEMA20(deriv.priceHistory, null);
  } else deriv.ema20 = calcDerivEMA20([price], deriv.ema20);
  deriv.ema20Value = deriv.ema20;
  return deriv.ema20;
}
function getVolatilityPct() {
  const n = DERIV_DEFAULTS.VOLATILITY_TICKS;
  if (deriv.priceHistory.length < n) return null;
  const slice = deriv.priceHistory.slice(-n);
  const hi = Math.max(...slice); const lo = Math.min(...slice);
  if (!lo) return null;
  const pct = ((hi - lo) / lo) * 100;
  deriv.volatilityPct = Number(pct.toFixed(4));
  return deriv.volatilityPct;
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
function resetTradeState() {
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null;
  deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null;
  deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null;
  deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0;
  deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0;
  deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0;
  deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null;
  deriv.tradeRisk = null; deriv.hl = null; deriv.hlScanning = false; derivClosing = false;
}
export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. HL OVERLAP Stake $0.35/leg $0.70 total | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code entered`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Code 1234 accepted | Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET to $0 | Journal KEPT | Ready HL OVERLAP $0.35/leg`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
    log(`V17-HL FRESH START ON DEPLOY: Closing ALL open trades, KEEPING records (no wipe) - starting NOW`);
    try {
      const openIds = (await derivFetchOpenContractIds()) || [];
      log(`V17-HL FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
      for (const id of openIds) {
        const balBefore = await derivFetchBalance();
        const sold = await derivWsSell(id);
        await new Promise((r) => setTimeout(r, 4000));
        const balAfter = await derivFetchBalance();
        const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
        log(`V17-HL FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted)`);
      }
    } catch (e) { log(`V17-HL FRESH START: Close-all failed (non-fatal): ${e.message}`); }
    const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
    resetTradeState();
    deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
    deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
    const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
    log(`V17-HL FRESH START DONE: KEPT records - Daily PnL $${prevDaily} Trades ${prevTrades} NOT wiped. Session ${deriv.sessionEndsAt} | Ready HL OVERLAP $0.35/leg $0.70 total | Symbol ${getSymbol()}`);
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
    resolvedSymbol = 'stpRNG'; publicSymbolDiscovered = true;
    log(`Public WS open - subscribing Step Index stpRNG directly, NO discovery, NO fallback`);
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
  derivPublicWs.on('close', (code) => {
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
function hlLegById(id) {
  if (!deriv.hl) return null;
  if (Number(deriv.hl.higher?.contractId) === Number(id)) return deriv.hl.higher;
  if (Number(deriv.hl.lower?.contractId) === Number(id)) return deriv.hl.lower;
  return null;
}
function applyDerivRealPoc(poc) {
  if (!poc || !deriv.inTrade) return;
  const pocId = Number(poc.contract_id);
  const leg = hlLegById(pocId);
  if (!leg) return;
  const profit = Number(poc.profit);
  if (Number.isFinite(profit)) leg.profit = Number(profit.toFixed(4));
  const isSold = poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold';
  if (isSold) leg.sold = true;
  const sellPrice = Number(poc.sell_price);
  if (Number.isFinite(sellPrice)) leg.sellPrice = sellPrice;
  const entrySpot = Number(poc.entry_spot ?? poc.entry_tick);
  if (Number.isFinite(entrySpot) && entrySpot > 0) {
    leg.entrySpot = entrySpot;
    if (!deriv.derivEntrySpot) { deriv.derivEntrySpot = entrySpot; deriv.entryPrice = entrySpot; }
  }
  const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
  if (Number.isFinite(exitSpot) && exitSpot > 0) { leg.exitSpot = exitSpot; deriv.derivExitSpot = exitSpot; }
  const cur = Number(poc.current_price ?? poc.current_spot ?? poc.spot);
  if (Number.isFinite(cur) && cur > 0) {
    deriv.lastTradePrice = cur;
    if (deriv.tradePeakPrice === null || cur > deriv.tradePeakPrice) deriv.tradePeakPrice = cur;
    if (deriv.tradeLowPrice === null || cur < deriv.tradeLowPrice) deriv.tradeLowPrice = cur;
  }
  const total = Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
  deriv.derivRealPnl = total; deriv.derivRealPnlAt = Date.now(); deriv.livePnl = total;
  if (total > deriv.peakPnl) deriv.peakPnl = total;
  if (total > (deriv.tradePeakPnl || 0)) deriv.tradePeakPnl = total;
  if (total < (deriv.tradeLowestPnl ?? 0)) deriv.tradeLowestPnl = total;
  deriv.tradeFallFromPeak = Number(((deriv.tradePeakPnl || 0) - total).toFixed(4));
  if (isSold) log(`HL LEG CLOSED: ${leg.type} Contract ${pocId} profit $${leg.profit} | Pair total $${total} | Higher sold=${!!deriv.hl.higher.sold} Lower sold=${!!deriv.hl.lower.sold}`);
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
        const poc = msg.proposal_open_contract;
        applyDerivRealPoc(poc);
        const reqIdPoc = msg.req_id;
        if (reqIdPoc && derivTradePending.has(reqIdPoc)) { const p = derivTradePending.get(reqIdPoc); derivTradePending.delete(reqIdPoc); clearTimeout(p.timer); p.resolve(msg); }
        if (deriv.inTrade && deriv.hl?.higher?.sold && deriv.hl?.lower?.sold) {
          checkHLExit(deriv.lastPrice || deriv.entryPrice).catch((e) => log(`HL settle check fail: ${e.message}`));
        }
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code) => { log(`Trade WS closed AppID=${appIdLabel} code:${code}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error AppID=${appIdLabel}: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try { const { wsUrl, otpToken } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID), otpToken); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID, null); }
}
// ---- HL SMART SCANNER ----
async function hlProposal(contractType, offset, duration) {
  const barrier = contractType === 'HIGHER' ? `-${offset.toFixed(1)}` : `+${offset.toFixed(1)}`;
  const payload = {
    proposal: 1, amount: DERIV_DEFAULTS.STAKE, basis: 'stake',
    contract_type: contractType, currency: deriv.currency || 'USD',
    underlying_symbol: getSymbol(), duration, duration_unit: DERIV_DEFAULTS.DURATION_UNIT,
    barrier,
  };
  const res = await derivTradeWsSend(payload);
  if (res.error) throw new Error(`${contractType} off=${barrier} dur=${duration}t: ${res.error.code} - ${res.error.message}`);
  const p = res.proposal || {};
  if (!p.id) throw new Error(`${contractType} off=${barrier} dur=${duration}t: no proposal id`);
  return {
    id: p.id, type: contractType, barrier, offset, duration,
    payout: Number(p.payout), askPrice: Number(p.ask_price ?? DERIV_DEFAULTS.STAKE),
    spot: Number(p.spot), raw: p,
  };
}
async function hlScanBest(tickPrice) {
  await connectDerivTradeWs();
  const jobs = [];
  for (const duration of DERIV_DEFAULTS.HL_DURATIONS) {
    for (const offset of DERIV_DEFAULTS.HL_OFFSETS) {
      jobs.push((async () => {
        const [h, l] = await Promise.all([
          hlProposal('HIGHER', offset, duration),
          hlProposal('LOWER', offset, duration),
        ]);
        const totalStake = DERIV_DEFAULTS.STAKE * 2;
        const insideProfit = Number((h.payout + l.payout - totalStake).toFixed(4));
        const outsideLoss = Number((totalStake - Math.min(h.payout, l.payout)).toFixed(4));
        const denom = insideProfit + outsideLoss;
        const breakeven = denom > 0 ? outsideLoss / denom : 1;
        return { duration, offset, higher: h, lower: l, totalStake, insideProfit, outsideLoss, breakeven };
      })().catch((e) => { log(`HL SCAN SKIP: ${e.message}`); return null; }));
    }
  }
  const results = (await Promise.all(jobs)).filter(Boolean)
    .filter((r) => Number.isFinite(r.higher.payout) && Number.isFinite(r.lower.payout));
  if (!results.length) throw new Error('HL scan: all proposals failed. Check log for Deriv barrier/duration errors');
  const good = results.filter((r) => r.insideProfit >= DERIV_DEFAULTS.HL_MIN_INSIDE_PROFIT && r.breakeven <= DERIV_DEFAULTS.HL_MAX_BREAKEVEN);
  const pool = good.length ? good : results;
  pool.sort((a, b) => (a.breakeven - b.breakeven) || (b.insideProfit - a.insideProfit));
  const best = pool[0];
  log(`HL SCAN @ ${tickPrice}: ${results.length} setups, ${good.length} qualify | BEST dur=${best.duration}t offset=±${best.offset.toFixed(1)} payoutH=$${best.higher.payout} payoutL=$${best.lower.payout} inside=+$${best.insideProfit} outside=-$${best.outsideLoss} breakeven=${(best.breakeven * 100).toFixed(1)}%${good.length ? '' : ' WARNING: none qualify, booking best available'}`);
  const top = [...results].sort((a, b) => a.breakeven - b.breakeven).slice(0, 5);
  for (const r of top) log(`HL SCAN TOP: dur=${r.duration}t off=±${r.offset.toFixed(1)} in=+$${r.insideProfit} out=-$${r.outsideLoss} BE=${(r.breakeven * 100).toFixed(1)}% payH=$${r.higher.payout} payL=$${r.lower.payout}`);
  return best;
}
async function hlBuyLeg(leg) {
  const buyRes = await derivTradeWsSend({ buy: leg.id, price: leg.askPrice });
  if (buyRes.error) throw new Error(`Buy ${leg.type} failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId;
  if (!contractId) throw new Error(`Buy ${leg.type} failed: no contract_id`);
  log(`HL Buy OK: ${leg.type} Contract ${contractId} barrier=${leg.barrier} dur=${leg.duration}t stake=$${DERIV_DEFAULTS.STAKE} payout=$${leg.payout}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8800 + (leg.type === 'HIGHER' ? 1 : 2) })); } catch {}
  return { ...leg, contractId: Number(contractId), profit: null, sold: false, entrySpot: null, exitSpot: null, sellPrice: null };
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
    applyDerivRealPoc(poc);
    const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
    return {
      exitSpot: Number.isFinite(exitSpot) && exitSpot > 0 ? exitSpot : null,
      profit: Number.isFinite(Number(poc.profit)) ? Number(Number(poc.profit).toFixed(4)) : null,
      sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null,
      isSold: poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold',
    };
  } catch (e) { return null; }
}
function getLivePnl() {
  if (!deriv.hl) return 0;
  return Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
}
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) { deriv.cooldownUntil = waitUntil; deriv.cooldownReason = 'WAIT20'; }
  log(`Cleared tick history after trade - waiting 20s before scanning again`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const contractId = deriv.currentContractId;
  const hlInfo = deriv.hl ? {
    duration: deriv.hl.duration, offset: deriv.hl.offset,
    insideProfit: deriv.hl.insideProfit, outsideLoss: deriv.hl.outsideLoss, breakeven: deriv.hl.breakeven,
    higher: { contractId: deriv.hl.higher.contractId, barrier: deriv.hl.higher.barrier, payout: deriv.hl.higher.payout, profit: deriv.hl.higher.profit, entrySpot: deriv.hl.higher.entrySpot, exitSpot: deriv.hl.higher.exitSpot },
    lower: { contractId: deriv.hl.lower.contractId, barrier: deriv.hl.lower.barrier, payout: deriv.hl.lower.payout, profit: deriv.hl.lower.profit, entrySpot: deriv.hl.lower.entrySpot, exitSpot: deriv.hl.lower.exitSpot },
    inside: pnl > 0,
  } : null;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = { peakPnl: Math.max(0, deriv.tradePeakPnl ?? deriv.peakPnl ?? 0), fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: Math.min(0, deriv.tradeLowestPnl ?? 0), steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice, hl: hlInfo };
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} HL_OVERLAP ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl}`);
  if (hlInfo) log(`HL MOVEMENT: dur=${hlInfo.duration}t offset=±${hlInfo.offset} | Higher profit $${hlInfo.higher.profit} | Lower profit $${hlInfo.lower.profit} | Inside=${hlInfo.inside} | Expected in +$${hlInfo.insideProfit} / out -$${hlInfo.outsideLoss} BE ${(hlInfo.breakeven * 100).toFixed(1)}% | High ${deriv.tradePeakPrice} Low ${deriv.tradeLowPrice} Ticks ${deriv.tradeTickCount || 0} Time ${durSec}s`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; deriv.cooldownReason = 'LOSS3'; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit - PAUSED until next 2h session`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit - PAUSED until next 2h session`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit - STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit - STOPPED for today`); }
  resetTradeState();
  await deps.saveDerivToDb();
}
async function checkHLExit(currentPrice) {
  if (!deriv.inTrade || !deriv.hl || derivClosing) return;
  deriv.tradeTickCount = (deriv.tradeTickCount || 0) + 1;
  if (currentPrice) {
    if (deriv.tradePeakPrice === null || currentPrice > deriv.tradePeakPrice) deriv.tradePeakPrice = currentPrice;
    if (deriv.tradeLowPrice === null || currentPrice < deriv.tradeLowPrice) deriv.tradeLowPrice = currentPrice;
    deriv.lastTradePrice = currentPrice;
  }
  const elapsedMs = deriv.tradeStartedAt ? Date.now() - deriv.tradeStartedAt : 0;
  const overdue = elapsedMs > 90000;
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold) && overdue) {
    log(`HL OVERDUE ${Math.round(elapsedMs / 1000)}s - polling both legs`);
    await derivFetchClosedInfo(deriv.hl.higher.contractId);
    await derivFetchClosedInfo(deriv.hl.lower.contractId);
  }
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold)) {
    if (elapsedMs > 180000) {
      derivClosing = true;
      const pnlForce = getLivePnl();
      log(`HL FORCE SETTLE after 180s: Higher sold=${!!deriv.hl.higher.sold} Lower sold=${!!deriv.hl.lower.sold} PnL $${pnlForce}`);
      const balanceAfter = await derivFetchBalance();
      await derivSettleTrade({ pnl: pnlForce, exitReason: 'HL_FORCE_CLEARED_TIMEOUT', exitPrice: deriv.derivExitSpot || currentPrice || deriv.entryPrice, dbTradeId: deriv._dbTradeId, balanceBefore: deriv.balance, balanceAfter });
    }
    return;
  }
  derivClosing = true;
  const balanceBefore = deriv.balance;
  const pnl = Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
  const exitPrice = deriv.hl.higher.exitSpot || deriv.hl.lower.exitSpot || deriv.derivExitSpot || currentPrice || deriv.entryPrice;
  const balanceAfter = await derivFetchBalance();
  await derivSettleTrade({ pnl, exitReason: pnl > 0 ? 'HL_INSIDE_BOTH_WIN' : 'HL_OUTSIDE_ONE_WIN', exitPrice, dbTradeId: deriv._dbTradeId, balanceBefore, balanceAfter });
}
export async function derivPlaceTrade(a, b, c) {
  // New: derivPlaceTrade(tickPrice, entryKind). Old calls with (type, tickPrice, kind) still work.
  const tickPrice = typeof a === 'number' ? a : b;
  const entryKind = typeof a === 'number' ? (b || 'HL_OVERLAP') : (c || 'HL_OVERLAP');
  if (deriv.inTrade || deriv.hlScanning || derivClosing) return false;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return false;
  deriv.hlScanning = true;
  try {
    const balanceBefore = await derivFetchBalance();
    log(`HL OVERLAP SCAN+BOOK @ ${tickPrice} | Stake $0.35/leg $0.70 total | Bal before: ${balanceBefore ?? 'unknown'}`);
    const best = await hlScanBest(tickPrice);
    deriv.inTrade = true; deriv.currentType = 'HL_OVERLAP'; deriv.entryPrice = tickPrice;
    deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = tickPrice;
    deriv.tradeStartedAt = Date.now(); deriv.tradeReason = 'HL_OVERLAP'; deriv.tradeMode = 'HL_WS';
    deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0;
    deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0;
    deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0;
    deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null;
    deriv.lastEntryKind = entryKind; deriv.currentStake = 0.70;
    deriv.tradeRisk = { stakePerLeg: 0.35, duration: best.duration, offset: best.offset, insideProfit: best.insideProfit, outsideLoss: best.outsideLoss, breakeven: best.breakeven };
    deriv.hl = { ...best, higher: { ...best.higher, contractId: null, profit: null, sold: false }, lower: { ...best.lower, contractId: null, profit: null, sold: false } };
    await deps.saveDerivToDb();

    const settled = await Promise.allSettled([hlBuyLeg(best.higher), hlBuyLeg(best.lower)]);
    const [hRes, lRes] = settled;
    if (hRes.status === 'rejected' || lRes.status === 'rejected') {
      const okLeg = hRes.status === 'fulfilled' ? hRes.value : (lRes.status === 'fulfilled' ? lRes.value : null);
      const err = hRes.status === 'rejected' ? hRes.reason : lRes.reason;
      log(`HL PAIR BUY FAIL: ${err.message} | Emergency sell naked leg: ${okLeg ? okLeg.contractId : 'none'}`);
      if (okLeg) await derivWsSell(okLeg.contractId);
      resetTradeState();
      deriv.cooldownUntil = Date.now() + 30000; deriv.cooldownReason = 'WAIT20';
      await deps.saveDerivToDb();
      return false;
    }
    deriv.hl.higher = hRes.value;
    deriv.hl.lower = lRes.value;
    deriv.currentContractId = `${hRes.value.contractId}/${lRes.value.contractId}`;
    deriv.hlScanning = false;

    // Get real entry spots
    await derivFetchClosedInfo(hRes.value.contractId);
    await derivFetchClosedInfo(lRes.value.contractId);
    const realEntry = deriv.hl.higher.entrySpot || deriv.hl.lower.entrySpot || tickPrice;
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry;

    deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({
      tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr,
      symbol: getSymbol(), type: 'HL_OVERLAP', stake: 0.70,
      entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED',
      contractId: String(deriv.currentContractId), closedAt: new Date().toISOString(),
    });
    deriv._dbTradeId = dbTradeId;
    log(`Bought HL_OVERLAP Higher ${hRes.value.contractId} Lower ${lRes.value.contractId} | dur=${best.duration}t offset=±${best.offset} | REAL Entry ${realEntry} | Tunnel (${(realEntry - best.offset).toFixed(1)} , ${(realEntry + best.offset).toFixed(1)}) | Inside +$${best.insideProfit} Outside -$${best.outsideLoss} BE ${(best.breakeven * 100).toFixed(1)}%`);
    await deps.saveDerivToDb();
    return true;
  } catch (e) {
    log(`HL Trade fail - NO FALLBACK: ${e.message}`);
    resetTradeState();
    deriv.cooldownUntil = Date.now() + 30000; deriv.cooldownReason = 'WAIT20';
    try { await deps.saveDerivToDb(); } catch {}
    return false;
  } finally {
    deriv.hlScanning = false;
  }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) { await freshStartOnDeploy(); }
  resetSessionIfNeeded();
  if (deriv.inTrade) { await checkHLExit(price); return; }
  if (deriv.hlScanning) return;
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
  deriv.lastSignal = `HL_OVERLAP_SCAN | Step ${price.toFixed(1)} | $0.35/leg | Scanning offsets ${DERIV_DEFAULTS.HL_OFFSETS.join('/')} durations ${DERIV_DEFAULTS.HL_DURATIONS.join('/')}t`;
  await derivPlaceTrade(price, 'HL_OVERLAP_SMART');
}