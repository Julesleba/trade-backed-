// ==========================================
// deriv.js - V27-HYBRID-WATCH-SCAN - Higher/Lower Overlapping Channel - 1HZ10V
// WATCH: 30 ticks chart, range5<=0.15 calm only, wild skips tick
// SCAN: offsets 0.15/0.10/0.20, durations 7t/5t/10t, cached setup first
// BOOK ONLY: insideProfit >= $0.25 AND breakeven <= 45%, else skip, NO force
// HIGHER barrier -offset + LOWER barrier +offset, $0.35/leg $0.70 total
// TEST_MODE: Session/Daily stop OFF (demo), NO 3-loss pause, NO wait, stop 150
// UNTOUCHED: OTP WS, REAL PnL POC, Fresh Start KEEPS records, CLEAR 1234
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export const DERIV_DEFAULTS = {
  SYMBOL: '1HZ10V',
  FALLBACK_SYMBOL: '1HZ10V',
  STAKE: 0.35,
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 750),
  EMA_PERIOD: 20,
  POST_TRADE_WAIT_MS: 0,
  HL_OFFSETS: [0.15, 0.10, 0.20],
  HL_DUR_PREF: [7, 5, 10],
  HL_BOOK_INSIDE: Number(process.env.DERIV_HL_BOOK_INSIDE || 0.25),
  HL_BOOK_BREAKEVEN: Number(process.env.DERIV_HL_BOOK_BE || 0.45),
  WATCH_MIN_TICKS: Number(process.env.DERIV_WATCH_TICKS || 30),
  WATCH_RANGE5_MAX: Number(process.env.DERIV_WATCH_RANGE5 || 0.15),
  WATCH_ONLY: String(process.env.DERIV_WATCH_ONLY ?? '0') === '1',
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 2.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 3.00),
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
  TEST_MODE: String(process.env.DERIV_TEST_MODE ?? '1') === '1',
  TEST_TARGET_TRADES: Number(process.env.DERIV_TEST_TARGET_TRADES || 150),
  STOP_LOSS: Number(process.env.DERIV_STOP_LOSS || 0.38),
  LOCK_AT: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_ARM_ABOVE: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_STEP: Number(process.env.DERIV_LOCK_STEP || 0.01),
  LOCK_BUFFER: Number(process.env.DERIV_LOCK_BUFFER || 0.005),
};
function isTestMode() { return DERIV_DEFAULTS.TEST_MODE && DERIV_MODE === 'demo'; }
export function getDerivRisk() {
  return { stake: DERIV_DEFAULTS.STAKE, multiplier: DERIV_DEFAULTS.MULTIPLIER, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, dailyProfit: DERIV_DEFAULTS.DAILY_PROFIT, dailyLoss: DERIV_DEFAULTS.DAILY_LOSS, testMode: isTestMode(), testTargetTrades: DERIV_DEFAULTS.TEST_TARGET_TRADES, watchOnly: DERIV_DEFAULTS.WATCH_ONLY, watchTicks: DERIV_DEFAULTS.WATCH_MIN_TICKS, watchRange5: DERIV_DEFAULTS.WATCH_RANGE5_MAX, hlBookInside: DERIV_DEFAULTS.HL_BOOK_INSIDE, hlBookBreakeven: DERIV_DEFAULTS.HL_BOOK_BREAKEVEN, hlOffsets: DERIV_DEFAULTS.HL_OFFSETS };
}
export function setDerivRisk(next = {}) {
  const prev = getDerivRisk();
  if (next.stopLoss !== undefined) { const v = Number(next.stopLoss); if (!Number.isFinite(v) || v <= 0 || v > 5) return { ok: false, error: 'Stop Loss must be 0.01 - 5.00' }; DERIV_DEFAULTS.STOP_LOSS = Number(v.toFixed(4)); }
  if (next.lockAt !== undefined) { const v = Number(next.lockAt); if (!Number.isFinite(v) || v <= 0 || v > 5) return { ok: false, error: 'Lock Profit must be 0.01 - 5.00' }; DERIV_DEFAULTS.LOCK_AT = Number(v.toFixed(4)); DERIV_DEFAULTS.LOCK_ARM_ABOVE = Number(v.toFixed(4)); }
  if (next.lockStep !== undefined) { const v = Number(next.lockStep); if (!Number.isFinite(v) || v <= 0 || v > 1) return { ok: false, error: 'Lock Step must be 0.01 - 1.00' }; DERIV_DEFAULTS.LOCK_STEP = Number(v.toFixed(4)); }
  if (next.lockBuffer !== undefined) { const v = Number(next.lockBuffer); if (!Number.isFinite(v) || v < 0 || v > 1) return { ok: false, error: 'Buffer must be 0 - 1.00' }; DERIV_DEFAULTS.LOCK_BUFFER = Number(v.toFixed(4)); }
  log(`ADMIN RISK UPDATED: HL stake fixed $0.35/leg`);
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
  currentType: null, currentStake: 0.70, tradesToday: 0, winsToday: 0, lossesToday: 0,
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
let hlCachedSetup = null;
let hlConfig = null;
let hlDiscoverPromise = null;
export function setDerivState(next) { if (next.risk) { delete next.risk; } deriv = { ...deriv, ...next }; }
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
  const sessionId = `${dateStr}-${String(sessionStartHour).padStart(2, '0')}`;
  const sessionLabel = `${String(sessionStartHour).padStart(2, '0')}:00-${String((sessionStartHour + 2) % 24).padStart(2, '0')}:00`;
  return { dateStr, sessionId, sessionLabel };
}
function resetSessionIfNeeded() {
  const info = getSessionInfo();
  if (deriv.sessionId !== info.sessionId) {
    const old = deriv.sessionId;
    deriv.sessionId = info.sessionId; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = info.sessionLabel;
    if (old) log(`New session ${info.sessionLabel} Lagos. ${isTestMode() ? `TEST_MODE session stop OFF | Target ${DERIV_DEFAULTS.TEST_TARGET_TRADES} trades` : `Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`}`);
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
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | W: ${y.wins} | L: ${y.losses} | PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). HL V27-HYBRID $0.35/leg | ${isTestMode() ? `TEST_MODE ON target ${DERIV_DEFAULTS.TEST_TARGET_TRADES}, session/daily stop OFF, NO 3-loss pause, NO wait` : `Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET | Journal KEPT`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
    log(`V27-HYBRID FRESH START: Closing ALL open trades, KEEPING records | TEST_MODE=${isTestMode()} WATCH_ONLY=${DERIV_DEFAULTS.WATCH_ONLY}`);
    try {
      const openIds = (await derivFetchOpenContractIds()) || [];
      log(`V27 FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
      for (const id of openIds) {
        const balBefore = await derivFetchBalance();
        const sold = await derivWsSell(id);
        await sleep(4000);
        const balAfter = await derivFetchBalance();
        const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
        log(`V27 FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted)`);
      }
    } catch (e) { log(`V27 FRESH START: Close-all failed (non-fatal): ${e.message}`); }
    const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
    resetTradeState();
    deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
    deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
    const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
    log(`V27 FRESH START DONE: KEPT Daily PnL $${prevDaily} Trades ${prevTrades} | Session ${deriv.sessionEndsAt} | Watch ${DERIV_DEFAULTS.WATCH_MIN_TICKS}t range5<=${DERIV_DEFAULTS.WATCH_RANGE5_MAX} + Scan offsets ${DERIV_DEFAULTS.HL_OFFSETS.join('/')} book in>=+$${DERIV_DEFAULTS.HL_BOOK_INSIDE} BE<=${DERIV_DEFAULTS.HL_BOOK_BREAKEVEN * 100}% NO force NO wait | ${getSymbol()} | TEST_MODE=${isTestMode()} target=${DERIV_DEFAULTS.TEST_TARGET_TRADES}`);
    try { await deps.saveDerivToDb(); } catch {}
    bootFreshDone = true;
  })();
  return bootFreshPromise;
}
let derivPublicWs = null; let derivPublicReconnect = null;
export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL}`);
  try { derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL); } catch (e) { log('Public WS create fail: ' + e.message); schedulePublicReconnect(); return; }
  derivPublicWs.on('open', () => {
    resolvedSymbol = '1HZ10V';
    log(`Public WS open - subscribing Volatility 10 (1s) 1HZ10V`);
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
    deriv.connected = false; derivPublicWs = null; log(`Public WS closed code:${code} - reconnect in 10s`); schedulePublicReconnect(10000);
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
  log(`OTP REQUEST: POST accounts/{id}/otp`);
  const res = await fetch(otpUrl, { method: 'POST', headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': String(DERIV_APP_ID).trim(), 'Content-Type': 'application/json' }, body: JSON.stringify({}), signal: AbortSignal.timeout(15000) });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch { data = {}; }
  log(`OTP RESP: HTTP ${res.status}`);
  if (!res.ok) { const code = data?.errors?.[0]?.code || data?.error?.code || ''; const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300); throw new Error(`OTP HTTP ${res.status} ${code}: ${msg}`); }
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  if (!wsUrl) throw new Error(`OTP returned no WS URL`);
  return { wsUrl };
}
let derivTradeWs = null; let derivTradeWsAuthorized = false; let derivTradeWsAppId = null; let derivTradeReqId = 1000; const derivTradePending = new Map();
function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    if (!derivTradeWs || derivTradeWs.readyState !== WebSocket.OPEN) { reject(new Error('Trade WS closed')); return; }
    const reqId = ++derivTradeReqId;
    const timer = setTimeout(() => { if (derivTradePending.has(reqId)) { derivTradePending.delete(reqId); reject(new Error(`WS trade timeout req_id ${reqId}`)); } }, 20000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try { derivTradeWs.send(JSON.stringify({ ...obj, req_id: reqId })); } catch (e) { clearTimeout(timer); derivTradePending.delete(reqId); reject(e); }
  });
}
function closeTradeWs(reason) {
  log(`WS Trade close: ${reason}`);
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
  const leg = hlLegById(Number(poc.contract_id));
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
  if (isSold) log(`HL LEG CLOSED: ${leg.type} ${poc.contract_id} profit $${leg.profit} | Pair $${total} | H sold=${!!deriv.hl.higher.sold} L sold=${!!deriv.hl.lower.sold}`);
}
async function connectDerivTradeWsViaUrl(wsUrl, appIdLabel) {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsAppId = null; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const isOtpUrl = wsUrl.includes('otp=');
  log(`Trying Trade WS (OTP URL): ${wsUrl.split('?')[0]}?otp=****`);
  derivTradeWsAppId = String(appIdLabel); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { reject(e); return; }
    derivTradeWs = ws;
    const timeout = setTimeout(() => { log(`Trade WS connect timeout`); reject(new Error('Trade WS connect timeout')); }, 15000);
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
        applyDerivRealPoc(msg.proposal_open_contract);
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
    ws.on('close', (code) => { log(`Trade WS closed code:${code}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try { const { wsUrl } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID)); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID); }
}
function parseDurationStr(s) {
  if (s === null || s === undefined) return null;
  const str = String(s).trim().toLowerCase();
  const m = str.match(/^(\d+)\s*(t|s|m|h|d)$/);
  if (m) return { value: Number(m[1]), unit: m[2] };
  const words = str.match(/^(\d+)\s*(tick|ticks|second|seconds|minute|minutes|hour|hours|day|days)$/);
  if (words) {
    const unitMap = { tick: 't', ticks: 't', second: 's', seconds: 's', minute: 'm', minutes: 'm', hour: 'h', hours: 'h', day: 'd', days: 'd' };
    return { value: Number(words[1]), unit: unitMap[words[2]] };
  }
  return null;
}
function durationMs(d) {
  const mult = { t: 1000, s: 1000, m: 60000, h: 3600000, d: 86400000 };
  return d.value * (mult[d.unit] || 60000);
}
function buildDurations(minD, maxD) {
  if (!minD) return [];
  let candidates;
  if (minD.unit === 't') candidates = [5, 7, 10];
  else if (minD.unit === 's') candidates = [15, 30, 60, 120, 300];
  else candidates = [minD.value, minD.value * 2, minD.value * 3, minD.value * 5];
  const out = [];
  for (const v of candidates) {
    if (v < minD.value) continue;
    const d = { value: v, unit: minD.unit };
    if (maxD && durationMs(d) > durationMs(maxD)) continue;
    out.push(d);
  }
  return out;
}
async function contractsFor(sym) {
  let res = await derivTradeWsSend({ contracts_for: sym });
  if (res.error) {
    log(`DISCOVER ${sym} v1 fail: ${res.error.code} ${res.error.message} - trying v2`);
    await sleep(300);
    await connectDerivTradeWs();
    res = await derivTradeWsSend({ contracts_for: 1, underlying_symbol: sym });
  }
  if (res.error) throw new Error(`${res.error.code} ${res.error.message}`);
  const list = res.contracts_for?.available || res.contracts_for || res.available || [];
  return Array.isArray(list) ? list : [];
}
async function hlDiscover() {
  if (hlConfig) return hlConfig;
  if (hlDiscoverPromise) return hlDiscoverPromise;
  hlDiscoverPromise = (async () => {
    await connectDerivTradeWs();
    const symbols = ['1HZ10V', 'R_10', '1HZ25V', 'R_25'];
    for (const sym of symbols) {
      try {
        const arr = await contractsFor(sym);
        const types = [...new Set(arr.map((c) => c.contract_type))];
        log(`DISCOVER ${sym}: ${arr.length} contracts | types: ${types.join(',')}`);
        for (const c of arr) {
          if (['HIGHER', 'LOWER'].includes(c.contract_type)) {
            log(`DISCOVER ${sym} ${c.contract_type}: minDur=${c.min_contract_duration} maxDur=${c.max_contract_duration} barrier=${c.barrier} expiry=${c.expiry_type}`);
          }
        }
        const byExpiry = (a, b) => {
          const rank = { tick: 0, intraday: 1, daily: 2 };
          return (rank[a.expiry_type] ?? 9) - (rank[b.expiry_type] ?? 9);
        };
        const hi = arr.filter((c) => c.contract_type === 'HIGHER').sort(byExpiry)[0];
        const lo = arr.filter((c) => c.contract_type === 'LOWER').sort(byExpiry).find((c) => c.expiry_type === hi?.expiry_type);
        if (hi && lo && sym === getSymbol()) {
          const minD = parseDurationStr(hi.min_contract_duration);
          const maxD = parseDurationStr(hi.max_contract_duration);
          const durations = buildDurations(minD, maxD);
          if (durations.length) {
            hlConfig = { symbol: sym, highType: 'HIGHER', lowType: 'LOWER', expiry: hi.expiry_type, durations };
            log(`DISCOVER CONFIG: ${sym} HIGHER/LOWER expiry=${hlConfig.expiry} durations=${durations.map((d) => d.value + d.unit).join('/')}`);
            return hlConfig;
          }
        }
        if (hi && lo) log(`DISCOVER ${sym} has HIGHER/LOWER but feed symbol is ${getSymbol()}`);
      } catch (e) {
        log(`DISCOVER ${sym} ERROR: ${e.message}`);
        if (/Trade WS closed/i.test(e.message)) { await sleep(3000); await connectDerivTradeWs(); }
      }
      await sleep(400);
    }
    throw new Error('HL_NOT_OFFERED_ON_1HZ10V - see DISCOVER lines');
  })();
  try { return await hlDiscoverPromise; }
  finally { hlDiscoverPromise = null; }
}
async function hlProposal(contractType, offset, dur) {
  const isHigh = contractType === hlConfig.highType;
  const barrier = isHigh ? `-${offset.toFixed(2)}` : `+${offset.toFixed(2)}`;
  const res = await derivTradeWsSend({
    proposal: 1, amount: DERIV_DEFAULTS.STAKE, basis: 'stake',
    contract_type: contractType, currency: deriv.currency || 'USD',
    underlying_symbol: getSymbol(), duration: dur.value, duration_unit: dur.unit,
    barrier,
  });
  if (res.error) throw new Error(`${contractType} off=${barrier} dur=${dur.value}${dur.unit}: ${res.error.code} - ${res.error.message}`);
  const p = res.proposal || {};
  if (!p.id) throw new Error(`${contractType} off=${barrier} dur=${dur.value}${dur.unit}: no proposal id`);
  return { id: p.id, type: contractType, barrier, offset, duration: dur.value, durationUnit: dur.unit, durationLabel: `${dur.value}${dur.unit}`, durationMs: durationMs(dur), payout: Number(p.payout), askPrice: Number(p.ask_price ?? DERIV_DEFAULTS.STAKE), spot: Number(p.spot) };
}
async function hlScanPair(offset, dur) {
  const h = await hlProposal(hlConfig.highType, offset, dur);
  await sleep(150);
  const l = await hlProposal(hlConfig.lowType, offset, dur);
  const totalStake = 0.70;
  const insideProfit = Number((h.payout + l.payout - totalStake).toFixed(4));
  const outsideLoss = Number((totalStake - Math.min(h.payout, l.payout)).toFixed(4));
  const denom = insideProfit + outsideLoss;
  const breakeven = denom > 0 ? outsideLoss / denom : 1;
  return { duration: dur.value, durationUnit: dur.unit, durationLabel: `${dur.value}${dur.unit}`, durationMs: durationMs(dur), offset, higher: h, lower: l, totalStake, insideProfit, outsideLoss, breakeven };
}
function hlQualifies(r) {
  return r.insideProfit >= DERIV_DEFAULTS.HL_BOOK_INSIDE && r.breakeven <= DERIV_DEFAULTS.HL_BOOK_BREAKEVEN;
}
async function hlScanBest(tickPrice) {
  await hlDiscover();
  await connectDerivTradeWs();
  if (hlCachedSetup) {
    try {
      const cached = await hlScanPair(hlCachedSetup.offset, hlCachedSetup.dur);
      log(`HL CACHED @ ${tickPrice}: dur=${cached.durationLabel} off=±${cached.offset} payH=$${cached.higher.payout} payL=$${cached.lower.payout} in=+$${cached.insideProfit} out=-$${cached.outsideLoss} BE=${(cached.breakeven * 100).toFixed(1)}%`);
      if (hlQualifies(cached)) return cached;
      log(`HL CACHED NO QUALIFY in>=+$${DERIV_DEFAULTS.HL_BOOK_INSIDE} BE<=${DERIV_DEFAULTS.HL_BOOK_BREAKEVEN * 100}% - rescanning`);
      hlCachedSetup = null;
    } catch (e) {
      log(`HL CACHED FAIL: ${e.message} - rescanning`);
      hlCachedSetup = null;
      await sleep(1000);
      await connectDerivTradeWs();
    }
  }
  const durations = [...hlConfig.durations].sort((a, b) => {
    const ia = DERIV_DEFAULTS.HL_DUR_PREF.indexOf(a.value);
    const ib = DERIV_DEFAULTS.HL_DUR_PREF.indexOf(b.value);
    return (ia === -1 ? 99 : ia) - (ib === -1 ? 99 : ib);
  });
  let bestSeen = null;
  for (const dur of durations) {
    for (const offset of DERIV_DEFAULTS.HL_OFFSETS) {
      try {
        const r = await hlScanPair(offset, dur);
        if (!bestSeen || r.insideProfit > bestSeen.insideProfit) bestSeen = r;
        log(`HL SCAN: dur=${r.durationLabel} off=±${offset} payH=$${r.higher.payout} payL=$${r.lower.payout} in=+$${r.insideProfit} out=-$${r.outsideLoss} BE=${(r.breakeven * 100).toFixed(1)}%`);
        if (hlQualifies(r)) {
          hlCachedSetup = { offset, dur };
          log(`HL BOOK NOW: dur=${r.durationLabel} off=±${offset} in=+$${r.insideProfit} BE=${(r.breakeven * 100).toFixed(1)}% cached`);
          return r;
        }
      } catch (e) {
        log(`HL SCAN SKIP: dur=${dur.value}${dur.unit} off=±${offset}: ${e.message}`);
        if (/RateLimit|Trade WS closed/i.test(e.message)) { await sleep(3000); await connectDerivTradeWs(); }
      }
      await sleep(200);
    }
  }
  log(`HL NO QUALIFY @ ${tickPrice}: best in=${bestSeen ? '+$' + bestSeen.insideProfit + ' dur=' + bestSeen.durationLabel + ' off=±' + bestSeen.offset + ' BE=' + (bestSeen.breakeven * 100).toFixed(1) + '%' : 'none'} need in>=+$${DERIV_DEFAULTS.HL_BOOK_INSIDE} BE<=${DERIV_DEFAULTS.HL_BOOK_BREAKEVEN * 100}% - SKIP, no force trade`);
  return null;
}
async function hlBuyLeg(leg) {
  const buyRes = await derivTradeWsSend({ buy: leg.id, price: leg.askPrice });
  if (buyRes.error) throw new Error(`Buy ${leg.type} failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId;
  if (!contractId) throw new Error(`Buy ${leg.type} failed: no contract_id`);
  log(`HL Buy OK: ${leg.type} ${contractId} barrier=${leg.barrier} dur=${leg.durationLabel} stake=$0.35 payout=$${leg.payout}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8800 + (leg.type === hlConfig.highType ? 1 : 2) })); } catch {}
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
    return { exitSpot: Number.isFinite(exitSpot) && exitSpot > 0 ? exitSpot : null, profit: Number.isFinite(Number(poc.profit)) ? Number(Number(poc.profit).toFixed(4)) : null, sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null, isSold: poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold' };
  } catch (e) { return null; }
}
function getLivePnl() {
  if (!deriv.hl) return 0;
  return Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
}
function derivClearAfterTrade() {
  deriv.cooldownUntil = null;
  deriv.cooldownReason = null;
  log(`Trade settled - keep reading chart, history ${deriv.priceHistory.length} ticks, no wait`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const hlInfo = deriv.hl ? {
    duration: deriv.hl.durationLabel, offset: deriv.hl.offset,
    insideProfit: deriv.hl.insideProfit, outsideLoss: deriv.hl.outsideLoss, breakeven: deriv.hl.breakeven,
    higher: { contractId: deriv.hl.higher.contractId, type: deriv.hl.higher.type, barrier: deriv.hl.higher.barrier, payout: deriv.hl.higher.payout, profit: deriv.hl.higher.profit, entrySpot: deriv.hl.higher.entrySpot, exitSpot: deriv.hl.higher.exitSpot },
    lower: { contractId: deriv.hl.lower.contractId, type: deriv.hl.lower.type, barrier: deriv.hl.lower.barrier, payout: deriv.hl.lower.payout, profit: deriv.hl.lower.profit, entrySpot: deriv.hl.lower.entrySpot, exitSpot: deriv.hl.lower.exitSpot },
    inside: pnl > 0,
  } : null;
  const contractId = deriv.currentContractId; const entryPrice = deriv.entryPrice;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = { peakPnl: Math.max(0, deriv.tradePeakPnl ?? 0), fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: Math.min(0, deriv.tradeLowestPnl ?? 0), steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice, hl: hlInfo };
  deriv.lastResult = { type: 'HL_OVERLAP', pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} HL_OVERLAP ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: $${deriv.sessionPnl}`);
  if (hlInfo) log(`HL MOVEMENT: dur=${hlInfo.duration} off=±${hlInfo.offset} | H profit $${hlInfo.higher.profit} L profit $${hlInfo.lower.profit} | Inside=${hlInfo.inside} | Expected in +$${hlInfo.insideProfit} out -$${hlInfo.outsideLoss} BE ${(hlInfo.breakeven * 100).toFixed(1)}%`);
  if (isTestMode()) {
    const settled = deriv.winsToday + deriv.lossesToday;
    const rate = settled ? ((deriv.winsToday / settled) * 100).toFixed(1) : '0.0';
    log(`TEST_PROGRESS: ${settled}/${DERIV_DEFAULTS.TEST_TARGET_TRADES} settled | W:${deriv.winsToday} L:${deriv.lossesToday} Inside:${rate}% | PnL:$${deriv.dailyPnl}`);
    if (settled >= DERIV_DEFAULTS.TEST_TARGET_TRADES) { deriv.dailyStoppedReason = 'TEST_TARGET'; log(`TEST_TARGET HIT ${settled} trades - STOPPED for confirmation`); }
  }
  derivClearAfterTrade();
  if (!isTestMode()) {
    if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit hit - PAUSED`); }
    if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss hit - PAUSED`); }
    if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit hit - STOPPED`); }
    if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss hit - STOPPED`); }
  }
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
  const expectedMs = deriv.hl.durationMs || 60000;
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold) && elapsedMs > expectedMs + 30000) {
    log(`HL OVERDUE ${Math.round(elapsedMs / 1000)}s expected ${deriv.hl.durationLabel} - polling both legs`);
    await derivFetchClosedInfo(deriv.hl.higher.contractId);
    await sleep(200);
    await derivFetchClosedInfo(deriv.hl.lower.contractId);
  }
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold)) {
    if (elapsedMs > expectedMs + 120000) {
      derivClosing = true;
      const pnlForce = getLivePnl();
      log(`HL FORCE SETTLE: H sold=${!!deriv.hl.higher.sold} L sold=${!!deriv.hl.lower.sold} PnL $${pnlForce}`);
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
  const tickPrice = typeof a === 'number' ? a : b;
  const entryKind = typeof a === 'number' ? (b || 'HL_OVERLAP') : (c || 'HL_OVERLAP');
  if (deriv.inTrade || deriv.hlScanning || derivClosing) return false;
  deriv.hlScanning = true;
  let boughtHigher = null;
  try {
    const balanceBefore = await derivFetchBalance();
    log(`HL HYBRID CALM SCAN+BOOK @ ${tickPrice} | $0.35/leg $0.70 total | Bal: ${balanceBefore ?? 'unknown'} | TEST_MODE=${isTestMode()}`);
    const best = await hlScanBest(tickPrice);
    if (!best) {
      deriv.hlScanning = false;
      deriv.cooldownUntil = Date.now() + 5000;
      deriv.cooldownReason = 'NO_QUALIFY';
      return false;
    }
    deriv.inTrade = true; deriv.currentType = 'HL_OVERLAP'; deriv.entryPrice = tickPrice;
    deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = tickPrice;
    deriv.tradeStartedAt = Date.now(); deriv.tradeReason = 'HL_OVERLAP'; deriv.tradeMode = 'HL_WS';
    deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0;
    deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0;
    deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0;
    deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null;
    deriv.lastEntryKind = entryKind; deriv.currentStake = 0.70;
    deriv.tradeRisk = { stakePerLeg: 0.35, duration: best.durationLabel, offset: best.offset, insideProfit: best.insideProfit, outsideLoss: best.outsideLoss, breakeven: best.breakeven };
    deriv.hl = { ...best, higher: { ...best.higher, contractId: null, profit: null, sold: false }, lower: { ...best.lower, contractId: null, profit: null, sold: false } };
    await deps.saveDerivToDb();
    boughtHigher = await hlBuyLeg(best.higher);
    deriv.hl.higher = boughtHigher;
    await sleep(150);
    const boughtLower = await hlBuyLeg(best.lower);
    deriv.hl.lower = boughtLower;
    deriv.currentContractId = `${boughtHigher.contractId}/${boughtLower.contractId}`;
    deriv.hlScanning = false;
    await derivFetchClosedInfo(boughtHigher.contractId);
    await sleep(150);
    await derivFetchClosedInfo(boughtLower.contractId);
    const realEntry = deriv.hl.higher.entrySpot || deriv.hl.lower.entrySpot || tickPrice;
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry;
    deriv.tradesToday += 1;
    deriv._dbTradeId = await deps.insertDerivTrade({
      tradeNumber: deriv.tradesToday, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr,
      symbol: getSymbol(), type: 'HL_OVERLAP', stake: 0.70,
      entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED',
      contractId: String(deriv.currentContractId), closedAt: new Date().toISOString(),
    });
    log(`Bought HL_OVERLAP H ${boughtHigher.contractId} L ${boughtLower.contractId} | dur=${best.durationLabel} off=±${best.offset} | Entry ${realEntry} | Tunnel (${(realEntry - best.offset).toFixed(2)}, ${(realEntry + best.offset).toFixed(2)}) | In +$${best.insideProfit} Out -$${best.outsideLoss} BE ${(best.breakeven * 100).toFixed(1)}%`);
    await deps.saveDerivToDb();
    return true;
  } catch (e) {
    log(`HL Trade fail - NO FALLBACK: ${e.message}`);
    if (boughtHigher && !deriv.hl?.lower?.contractId) {
      log(`HL Emergency sell naked Higher ${boughtHigher.contractId}`);
      await derivWsSell(boughtHigher.contractId);
    }
    resetTradeState();
    deriv.cooldownUntil = Date.now() + (/HL_NOT_OFFERED|all proposals failed/.test(e.message) ? 3600000 : 5000);
    deriv.cooldownReason = 'ERROR';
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
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) { deriv.cooldownUntil = null; deriv.cooldownReason = null; }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (isTestMode()) {
    if (deriv.dailyStoppedReason === 'TEST_TARGET') { deriv.lastSignal = `TEST_TARGET HIT ${DERIV_DEFAULTS.TEST_TARGET_TRADES} trades - STOPPED`; return; }
    if ((deriv.winsToday + deriv.lossesToday) >= DERIV_DEFAULTS.TEST_TARGET_TRADES) { deriv.dailyStoppedReason = 'TEST_TARGET'; return; }
  } else {
    if (deriv.dailyStoppedReason) return;
    if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return;
    if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return;
    if (deriv.sessionStoppedReason) { deriv.lastSignal = `Session ${deriv.sessionEndsAt} PAUSED: ${deriv.sessionStoppedReason} $${deriv.sessionPnl}`; return; }
    if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) return;
    if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) return;
  }
  const hist = deriv.priceHistory;
  if (hist.length < DERIV_DEFAULTS.WATCH_MIN_TICKS) {
    deriv.lastSignal = `WATCHING chart ${hist.length}/${DERIV_DEFAULTS.WATCH_MIN_TICKS} ticks @ ${price}`;
    if (hist.length % 10 === 0) log(deriv.lastSignal);
    return;
  }
  const last5 = hist.slice(-5);
  const range5 = Math.max(...last5) - Math.min(...last5);
  const last20 = hist.slice(-20);
  const range20 = Math.max(...last20) - Math.min(...last20);
  const move10 = Math.abs(price - hist[hist.length - 11]);
  deriv.ema20Value = calcDerivEMA20(hist, deriv.ema20Value);
  deriv.lastSignal = `WATCH range5=${range5.toFixed(2)} range20=${range20.toFixed(2)} move10=${move10.toFixed(2)} ema20=${deriv.ema20Value ?? 'na'} @ ${price}`;
  if (range5 > DERIV_DEFAULTS.WATCH_RANGE5_MAX) {
    if (deriv.pollCount % 10 === 0) log(`${deriv.lastSignal} | SKIP wild, need range5<=${DERIV_DEFAULTS.WATCH_RANGE5_MAX}`);
    return;
  }
  log(`${deriv.lastSignal} | CALM PASS, scan narrow tunnel in>=+$${DERIV_DEFAULTS.HL_BOOK_INSIDE} BE<=${DERIV_DEFAULTS.HL_BOOK_BREAKEVEN * 100}%`);
  if (DERIV_DEFAULTS.WATCH_ONLY) {
    log(`WATCH_ONLY paper signal @ ${price}, no buy. Set DERIV_WATCH_ONLY=0 to book demo`);
    return;
  }
  await derivPlaceTrade(price, 'HL_OVERLAP_HYBRID_TEST');
}