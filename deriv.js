// ==========================================
// deriv.js - V26.3-HL-CAREFUL - Higher/Lower Overlapping Channel - 1HZ10V
// LOCKED: 5t only, offset +-0.10 only, $0.35/leg $0.70 total
// SCORE GATE: pass 5 of 6 AND insideEst>=26% MANDATORY
//   range20<=1.00 range10<=0.65 lastJump<=0.20 maxJump10<=0.35
//   trend10<=0.35 insideEst>=26%
// HARD REJECT: range20>1.40 OR lastJump>0.35 OR insideEst<26%
// QUOTE: inside >=$0.40, outside <=$0.15, BE <=28%, spotDiff<=0.10, confirmed twice
// SESSION: +$0.40 target / -$1.00 loss pause till next 2h session
// UNTOUCHED: OTP WS, REAL PnL POC, Fresh Start KEEPS records, CLEAR 1234
// ==========================================
import WebSocket from 'ws';
let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) deps.addDerivLog(m); }
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export const DERIV_DEFAULTS = {
  SYMBOL: '1HZ10V', FALLBACK_SYMBOL: '1HZ10V', STAKE: 0.35,
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 750),
  EMA_PERIOD: 20, POST_TRADE_WAIT_MS: 20000, HL_OFFSETS: [0.10],
  HL_BOOK_INSIDE: 0.40, HL_MAX_OUTSIDE: 0.15, HL_BOOK_BREAKEVEN: 0.28,
  GATE_MIN_HISTORY: 80, GATE_MIN_SCORE: 5,
  GATE_RANGE20: 1.00, GATE_RANGE10: 0.65,
  GATE_LAST_JUMP: 0.20, GATE_MAX_JUMP10: 0.35, GATE_TREND10: 0.35,
  GATE_MIN_INSIDE_EST: 0.26, GATE_MAX_SPOT_DIFF: 0.10,
  GATE_HARD_RANGE20: 1.40, GATE_HARD_LAST_JUMP: 0.35, GATE_HARD_MIN_INSIDE_EST: 0.26,
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 2.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 3.00),
  SESSION_LOSS: 1.00, SESSION_PROFIT: 0.40,
  STOP_LOSS: Number(process.env.DERIV_STOP_LOSS || 0.38),
  LOCK_AT: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_ARM_ABOVE: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_STEP: Number(process.env.DERIV_LOCK_STEP || 0.01),
  LOCK_BUFFER: Number(process.env.DERIV_LOCK_BUFFER || 0.005),
  COOLDOWN_MINUTES: 15,
};
export function getDerivRisk() {
  return { stake: DERIV_DEFAULTS.STAKE, multiplier: DERIV_DEFAULTS.MULTIPLIER, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, dailyProfit: DERIV_DEFAULTS.DAILY_PROFIT, dailyLoss: DERIV_DEFAULTS.DAILY_LOSS };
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
  gate: null, gateStats: { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 },
};
let derivClosing = false, bootFreshDone = false, bootFreshPromise = null;
let hlCachedSetup = null, hlConfig = null, hlDiscoverPromise = null, lastGateLogAt = 0;
export function setDerivState(next) { if (next.risk) delete next.risk; deriv = { ...deriv, ...next }; if (!deriv.gateStats) deriv.gateStats = { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 }; }
export function getDerivState() { return { ...deriv, risk: getDerivRisk() }; }
export function calcDerivEMA20(prices, prevEma) {
  if (!prices || !prices.length) return prevEma || null;
  const k = 2 / (DERIV_DEFAULTS.EMA_PERIOD + 1); let ema = prevEma;
  if (ema === null || ema === undefined) {
    const seed = prices.slice(0, DERIV_DEFAULTS.EMA_PERIOD);
    if (seed.length < DERIV_DEFAULTS.EMA_PERIOD) return null;
    ema = seed.reduce((a, b) => a + b, 0) / seed.length;
    for (const p of prices.slice(DERIV_DEFAULTS.EMA_PERIOD)) ema = p * k + ema * (1 - k);
    return Number(ema.toFixed(4));
  }
  return Number((prices[prices.length - 1] * k + ema * (1 - k)).toFixed(4));
}
// ---- SCORE CHART GATE 5/6 + insideEst MANDATORY ----
function estimateInsideChance(history, offset = 0.10, ticks = 5) {
  if (!history || history.length < DERIV_DEFAULTS.GATE_MIN_HISTORY) return null;
  let inside = 0, total = 0;
  for (let i = 0; i + ticks < history.length; i++) { if (Math.abs(history[i + ticks] - history[i]) < offset) inside++; total++; }
  return total ? inside / total : null;
}
export function hlChartGate(history, price) {
  const h = history || [];
  if (h.length < DERIV_DEFAULTS.GATE_MIN_HISTORY) return { ok: false, score: 0, reason: `GATE SIT OUT: warming history ${h.length}/${DERIV_DEFAULTS.GATE_MIN_HISTORY}` };
  const last20 = h.slice(-20), last10 = h.slice(-10);
  const range20 = Math.max(...last20) - Math.min(...last20);
  const range10 = Math.max(...last10) - Math.min(...last10);
  const lastJump = Math.abs(h[h.length - 1] - h[h.length - 2]);
  let maxJump10 = 0;
  for (let i = h.length - 10; i < h.length; i++) if (i > 0) maxJump10 = Math.max(maxJump10, Math.abs(h[i] - h[i - 1]));
  const trend10 = Math.abs(h[h.length - 1] - h[h.length - 10]);
  const est = estimateInsideChance(h);
  const m = { range20: +range20.toFixed(4), range10: +range10.toFixed(4), lastJump: +lastJump.toFixed(4), maxJump10: +maxJump10.toFixed(4), trend10: +trend10.toFixed(4), insideEst: est === null ? null : +est.toFixed(4), price };
  const checks = [
    ['range20', range20 <= DERIV_DEFAULTS.GATE_RANGE20],
    ['range10', range10 <= DERIV_DEFAULTS.GATE_RANGE10],
    ['lastJump', lastJump <= DERIV_DEFAULTS.GATE_LAST_JUMP],
    ['maxJump10', maxJump10 <= DERIV_DEFAULTS.GATE_MAX_JUMP10],
    ['trend10', trend10 <= DERIV_DEFAULTS.GATE_TREND10],
    ['insideEst', est !== null && est >= DERIV_DEFAULTS.GATE_MIN_INSIDE_EST],
  ];
  const score = checks.filter(([, ok]) => ok).length;
  const failed = checks.filter(([, ok]) => !ok).map(([name]) => name).join(',') || 'none';
  const hardFail = range20 > DERIV_DEFAULTS.GATE_HARD_RANGE20 ? `range20 ${m.range20} > hard ${DERIV_DEFAULTS.GATE_HARD_RANGE20}`
    : lastJump > DERIV_DEFAULTS.GATE_HARD_LAST_JUMP ? `lastJump ${m.lastJump} > hard ${DERIV_DEFAULTS.GATE_HARD_LAST_JUMP}`
    : (est === null || est < DERIV_DEFAULTS.GATE_HARD_MIN_INSIDE_EST) ? `insideEst ${est === null ? 'null' : (est * 100).toFixed(1) + '%'} < mandatory 26%` : null;
  if (hardFail) return { ok: false, score, failed, reason: `GATE SIT OUT HARD: ${hardFail} score=${score}/6 failed=${failed}`, ...m };
  if (score < DERIV_DEFAULTS.GATE_MIN_SCORE) return { ok: false, score, failed, reason: `GATE SIT OUT: score=${score}/6 need 5 failed=${failed}`, ...m };
  return { ok: true, score, failed, reason: `GATE PASS score=${score}/6 failed=${failed} range20=${m.range20} range10=${m.range10} jump=${m.lastJump} maxJump=${m.maxJump10} trend10=${m.trend10} insideEst=${(est * 100).toFixed(1)}%`, ...m };
}
function getSessionInfo() {
  const now = new Date();
  const dateStr = now.toLocaleDateString('en-CA', { timeZone: 'Africa/Lagos' });
  const hour = parseInt(now.toLocaleTimeString('en-GB', { timeZone: 'Africa/Lagos', hour: '2-digit', hour12: false }), 10);
  const s = Math.floor(hour / 2) * 2;
  return { dateStr, sessionId: `${dateStr}-${String(s).padStart(2, '0')}`, sessionLabel: `${String(s).padStart(2, '0')}:00-${String((s + 2) % 24).padStart(2, '0')}:00` };
}
function resetSessionIfNeeded() {
  const info = getSessionInfo();
  if (deriv.sessionId !== info.sessionId) {
    const old = deriv.sessionId;
    deriv.sessionId = info.sessionId; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = info.sessionLabel;
    if (old) log(`New session ${info.sessionLabel} Lagos. Session stop +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS}`);
  }
}
function sessionBlocked() {
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) deriv.sessionStoppedReason = `SESSION_PROFIT +$${deriv.sessionPnl}`;
  else if (deriv.sessionPnl <= -DERIV_DEFAULTS.SESSION_LOSS) deriv.sessionStoppedReason = `SESSION_LOSS $${deriv.sessionPnl}`;
  return deriv.sessionStoppedReason;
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
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  deriv.gateStats = { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 };
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). V26.3-HL-CAREFUL score5/6+insideEst>=26% 5t +-0.10 $0.35/leg | Session +$0.40/-$1.00`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl, prevTrades = deriv.tradesToday, prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET | Journal KEPT | History KEPT`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
    log(`V26.3-HL FRESH START: Closing ALL open trades, KEEPING records`);
    try {
      const openIds = (await derivFetchOpenContractIds()) || [];
      log(`V26.3-HL FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
      for (const id of openIds) {
        const balBefore = await derivFetchBalance(); const sold = await derivWsSell(id); await sleep(4000);
        const balAfter = await derivFetchBalance();
        const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
        log(`V26.3-HL FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted)`);
      }
    } catch (e) { log(`V26.3-HL FRESH START: Close-all failed (non-fatal): ${e.message}`); }
    const prevDaily = deriv.dailyPnl, prevTrades = deriv.tradesToday;
    resetTradeState(); hlCachedSetup = null;
    deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null;
    const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
    log(`V26.3-HL FRESH START DONE: KEPT Daily PnL $${prevDaily} Trades ${prevTrades} Session $${deriv.sessionPnl} | Score5/6 + insideEst>=26% MANDATORY | Session +$0.40/-$1.00`);
    try { await deps.saveDerivToDb(); } catch {}
    bootFreshDone = true;
  })();
  return bootFreshPromise;
}
let derivPublicWs = null, derivPublicReconnect = null;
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
  derivPublicWs.on('close', (code) => { if (derivPublicWs?._keepalive) clearInterval(derivPublicWs._keepalive); deriv.connected = false; derivPublicWs = null; log(`Public WS closed code:${code} - reconnect in 10s`); schedulePublicReconnect(10000); });
  derivPublicWs.on('error', (err) => log(`Public WS error: ${err.message}`));
}
function schedulePublicReconnect(delay = 10000) { if (derivPublicReconnect) return; derivPublicReconnect = setTimeout(() => { derivPublicReconnect = null; derivPublicWs = null; connectDerivPublic(); }, delay); }
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [data.balance, data.data?.balance, data.data?.amount, data.account?.balance, data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance, data.data?.balance_amount, data.result?.balance];
  for (const c of cand) { const n = Number(c); if (Number.isFinite(n) && n >= 0) return n; }
  if (Array.isArray(data.data)) for (const a of data.data) { const n = Number(a?.balance); if (Number.isFinite(n)) return n; }
  if (Array.isArray(data.accounts)) for (const a of data.accounts) { if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) { const n = Number(a.balance); if (Number.isFinite(n)) return n; } }
  return null;
}
async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) { deriv.lastBalanceError = 'Missing DERIV_ACCOUNT_ID or DERIV_TOKEN'; return null; }
  let lastErr = null;
  for (const url of [`${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`, `${DERIV_REST_BASE}/trading/v1/options/accounts`]) {
    try {
      const res = await fetch(url, { headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': DERIV_APP_ID, 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(8000) });
      const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
      if (!res.ok) { lastErr = `HTTP ${res.status}: ${text.slice(0, 200)}`; continue; }
      const bal = extractDerivBalance(data);
      if (bal !== null) { deriv.balance = bal; deriv.lastBalanceError = null; deriv.lastBalanceAt = Date.now(); const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency; if (cur) deriv.currency = cur; return bal; }
      lastErr = 'HTTP 200 but no balance field';
    } catch (e) { lastErr = e.message; }
  }
  deriv.lastBalanceError = lastErr || 'Unknown balance fetch error'; log(`DERIV BALANCE ERROR: ${deriv.lastBalanceError}`); return null;
}
async function derivGetTradeWsUrlViaOtp() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN || !DERIV_APP_ID) throw new Error('Missing DERIV_ACCOUNT_ID/DERIV_TOKEN/DERIV_APP_ID env for OTP');
  const res = await fetch(`${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}/otp`, { method: 'POST', headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': String(DERIV_APP_ID).trim(), 'Content-Type': 'application/json' }, body: JSON.stringify({}), signal: AbortSignal.timeout(15000) });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
  log(`OTP RESP: HTTP ${res.status}`);
  if (!res.ok) throw new Error(`OTP HTTP ${res.status} ${data?.errors?.[0]?.code || data?.error?.code || ''}: ${data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300)}`);
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  if (!wsUrl) throw new Error('OTP returned no WS URL');
  return { wsUrl };
}
let derivTradeWs = null, derivTradeWsAuthorized = false, derivTradeWsAppId = null, derivTradeReqId = 1000;
const derivTradePending = new Map();
function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    if (!derivTradeWs || derivTradeWs.readyState !== WebSocket.OPEN) return reject(new Error('Trade WS closed'));
    const reqId = ++derivTradeReqId;
    const timer = setTimeout(() => { if (derivTradePending.delete(reqId)) reject(new Error(`WS trade timeout req_id ${reqId}`)); }, 20000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try { derivTradeWs.send(JSON.stringify({ ...obj, req_id: reqId })); } catch (e) { clearTimeout(timer); derivTradePending.delete(reqId); reject(e); }
  });
}
function closeTradeWs(reason) {
  log(`WS Trade close: ${reason}`);
  if (derivTradeWs) try { derivTradeWs.close(); } catch {}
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
  const leg = hlLegById(Number(poc.contract_id)); if (!leg) return;
  const profit = Number(poc.profit); if (Number.isFinite(profit)) leg.profit = Number(profit.toFixed(4));
  const isSold = poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold';
  if (isSold) leg.sold = true;
  const sellPrice = Number(poc.sell_price); if (Number.isFinite(sellPrice)) leg.sellPrice = sellPrice;
  const entrySpot = Number(poc.entry_spot ?? poc.entry_tick);
  if (Number.isFinite(entrySpot) && entrySpot > 0) { leg.entrySpot = entrySpot; if (!deriv.derivEntrySpot) { deriv.derivEntrySpot = entrySpot; deriv.entryPrice = entrySpot; } }
  const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
  if (Number.isFinite(exitSpot) && exitSpot > 0) { leg.exitSpot = exitSpot; deriv.derivExitSpot = exitSpot; }
  const cur = Number(poc.current_price ?? poc.current_spot ?? poc.spot);
  if (Number.isFinite(cur) && cur > 0) { deriv.lastTradePrice = cur; if (deriv.tradePeakPrice === null || cur > deriv.tradePeakPrice) deriv.tradePeakPrice = cur; if (deriv.tradeLowPrice === null || cur < deriv.tradeLowPrice) deriv.tradeLowPrice = cur; }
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
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const isOtpUrl = wsUrl.includes('otp=');
  log(`Trying Trade WS (OTP URL): ${wsUrl.split('?')[0]}?otp=****`);
  derivTradeWsAppId = String(appIdLabel); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { return reject(e); }
    derivTradeWs = ws;
    const timeout = setTimeout(() => reject(new Error('Trade WS connect timeout')), 15000);
    ws.on('open', async () => {
      if (isOtpUrl) { derivTradeWsAuthorized = true; deriv.loginid = DERIV_ACCOUNT_ID; clearTimeout(timeout); return resolve(ws); }
      try {
        const auth = await derivTradeWsSend({ authorize: DERIV_TOKEN });
        if (auth.error) { clearTimeout(timeout); return reject(new Error(`Authorize failed: ${auth.error.code} - ${auth.error.message}`)); }
        derivTradeWsAuthorized = true; deriv.loginid = auth.authorize?.loginid || deriv.loginid; clearTimeout(timeout); resolve(ws);
      } catch (e) { clearTimeout(timeout); reject(e); }
    });
    ws.on('message', (data) => {
      let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
      if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
      if (msg.msg_type === 'proposal_open_contract' && msg.proposal_open_contract) {
        applyDerivRealPoc(msg.proposal_open_contract);
        if (msg.req_id && derivTradePending.has(msg.req_id)) { const p = derivTradePending.get(msg.req_id); derivTradePending.delete(msg.req_id); clearTimeout(p.timer); p.resolve(msg); }
        if (deriv.inTrade && deriv.hl?.higher?.sold && deriv.hl?.lower?.sold) checkHLExit(deriv.lastPrice || deriv.entryPrice).catch((e) => log(`HL settle check fail: ${e.message}`));
        return;
      }
      if (msg.req_id && derivTradePending.has(msg.req_id)) { const p = derivTradePending.get(msg.req_id); derivTradePending.delete(msg.req_id); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code) => { log(`Trade WS closed code:${code}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => log(`Trade WS error: ${err.message}`));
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
  let m = str.match(/^(\d+)\s*(t|s|m|h|d)$/); if (m) return { value: Number(m[1]), unit: m[2] };
  m = str.match(/^(\d+)\s*(tick|ticks|second|seconds|minute|minutes|hour|hours|day|days)$/);
  if (m) return { value: Number(m[1]), unit: { tick: 't', ticks: 't', second: 's', seconds: 's', minute: 'm', minutes: 'm', hour: 'h', hours: 'h', day: 'd', days: 'd' }[m[2]] };
  return null;
}
function durationMs(d) { return d.value * ({ t: 1000, s: 1000, m: 60000, h: 3600000, d: 86400000 }[d.unit] || 60000); }
function buildDurations(minD, maxD) {
  if (!minD) return [];
  const candidates = minD.unit === 't' ? [5] : minD.unit === 's' ? [15, 30, 60, 120, 300] : [minD.value, minD.value * 2, minD.value * 3, minD.value * 5];
  return candidates.filter((v) => v >= minD.value).map((v) => ({ value: v, unit: minD.unit })).filter((d) => !maxD || durationMs(d) <= durationMs(maxD));
}
async function contractsFor(sym) {
  let res = await derivTradeWsSend({ contracts_for: sym });
  if (res.error) { log(`DISCOVER ${sym} v1 fail: ${res.error.code} ${res.error.message} - trying v2`); await sleep(300); await connectDerivTradeWs(); res = await derivTradeWsSend({ contracts_for: 1, underlying_symbol: sym }); }
  if (res.error) throw new Error(`${res.error.code} ${res.error.message}`);
  const list = res.contracts_for?.available || res.contracts_for || res.available || [];
  return Array.isArray(list) ? list : [];
}
async function hlDiscover() {
  if (hlConfig) return hlConfig;
  if (hlDiscoverPromise) return hlDiscoverPromise;
  hlDiscoverPromise = (async () => {
    await connectDerivTradeWs();
    for (const sym of ['1HZ10V', 'R_10', '1HZ25V', 'R_25']) {
      try {
        const arr = await contractsFor(sym);
        log(`DISCOVER ${sym}: ${arr.length} contracts | types: ${[...new Set(arr.map((c) => c.contract_type))].join(',')}`);
        const byExpiry = (a, b) => ({ tick: 0, intraday: 1, daily: 2 }[a.expiry_type] ?? 9) - ({ tick: 0, intraday: 1, daily: 2 }[b.expiry_type] ?? 9);
        const hi = arr.filter((c) => c.contract_type === 'HIGHER').sort(byExpiry)[0];
        const lo = arr.filter((c) => c.contract_type === 'LOWER').sort(byExpiry).find((c) => c.expiry_type === hi?.expiry_type);
        if (hi && lo && sym === getSymbol()) {
          const durations = buildDurations(parseDurationStr(hi.min_contract_duration), parseDurationStr(hi.max_contract_duration));
          if (durations.length) { hlConfig = { symbol: sym, highType: 'HIGHER', lowType: 'LOWER', expiry: hi.expiry_type, durations }; log(`DISCOVER CONFIG: ${sym} HIGHER/LOWER expiry=${hlConfig.expiry} durations=${durations.map((d) => d.value + d.unit).join('/')} LOCKED 5t`); return hlConfig; }
        }
      } catch (e) { log(`DISCOVER ${sym} ERROR: ${e.message}`); if (/Trade WS closed/i.test(e.message)) { await sleep(3000); await connectDerivTradeWs(); } }
      await sleep(400);
    }
    throw new Error('HL_NOT_OFFERED_ON_1HZ10V - see DISCOVER lines');
  })();
  try { return await hlDiscoverPromise; } finally { hlDiscoverPromise = null; }
}
async function hlProposal(contractType, offset, dur) {
  const barrier = contractType === hlConfig.highType ? `-${offset.toFixed(2)}` : `+${offset.toFixed(2)}`;
  const res = await derivTradeWsSend({ proposal: 1, amount: DERIV_DEFAULTS.STAKE, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', underlying_symbol: getSymbol(), duration: dur.value, duration_unit: dur.unit, barrier });
  if (res.error) throw new Error(`${contractType} off=${barrier} dur=${dur.value}${dur.unit}: ${res.error.code} - ${res.error.message}`);
  const p = res.proposal || {}; if (!p.id) throw new Error(`${contractType} off=${barrier}: no proposal id`);
  return { id: p.id, type: contractType, barrier, offset, duration: dur.value, durationUnit: dur.unit, durationLabel: `${dur.value}${dur.unit}`, durationMs: durationMs(dur), payout: Number(p.payout), askPrice: Number(p.ask_price ?? DERIV_DEFAULTS.STAKE), spot: Number(p.spot) };
}
async function hlScanPair(offset, dur) {
  const h = await hlProposal(hlConfig.highType, offset, dur); await sleep(150);
  const l = await hlProposal(hlConfig.lowType, offset, dur);
  const totalStake = 0.70;
  const insideProfit = Number((h.payout + l.payout - totalStake).toFixed(4));
  const outsideLoss = Number((totalStake - Math.min(h.payout, l.payout)).toFixed(4));
  const breakeven = (insideProfit + outsideLoss) > 0 ? outsideLoss / (insideProfit + outsideLoss) : 1;
  const spotDiff = (Number.isFinite(h.spot) && Number.isFinite(l.spot)) ? Math.abs(h.spot - l.spot) : 999;
  return { duration: dur.value, durationUnit: dur.unit, durationLabel: `${dur.value}${dur.unit}`, durationMs: durationMs(dur), offset, higher: h, lower: l, totalStake, insideProfit, outsideLoss, breakeven, spotDiff: +spotDiff.toFixed(4) };
}
function quoteOk(r) {
  return r.insideProfit >= DERIV_DEFAULTS.HL_BOOK_INSIDE && r.outsideLoss <= DERIV_DEFAULTS.HL_MAX_OUTSIDE && r.breakeven <= DERIV_DEFAULTS.HL_BOOK_BREAKEVEN && r.spotDiff <= DERIV_DEFAULTS.GATE_MAX_SPOT_DIFF;
}
async function hlScanBest(tickPrice) {
  await hlDiscover(); await connectDerivTradeWs();
  const dur = hlConfig.durations[0], offset = 0.10;
  const r1 = await hlScanPair(offset, dur);
  log(`HL QUOTE1 @ ${tickPrice}: payH=$${r1.higher.payout} payL=$${r1.lower.payout} in=+$${r1.insideProfit} out=-$${r1.outsideLoss} BE=${(r1.breakeven * 100).toFixed(1)}% spotDiff=${r1.spotDiff}`);
  if (!quoteOk(r1)) throw new Error(`HL_QUOTE_BAD in=+$${r1.insideProfit} out=-$${r1.outsideLoss} BE=${(r1.breakeven * 100).toFixed(1)}% spotDiff=${r1.spotDiff} - sitting out`);
  await sleep(1000);
  const gate2 = hlChartGate(deriv.priceHistory, deriv.lastPrice);
  if (!gate2.ok) throw new Error(`HL_GATE_LOST_ON_CONFIRM ${gate2.reason} | range20=${gate2.range20} range10=${gate2.range10} jump=${gate2.lastJump} maxJump=${gate2.maxJump10} trend10=${gate2.trend10} insideEst=${gate2.insideEst}`);
  const r2 = await hlScanPair(offset, dur);
  log(`HL QUOTE2 CONFIRM: in=+$${r2.insideProfit} out=-$${r2.outsideLoss} BE=${(r2.breakeven * 100).toFixed(1)}% spotDiff=${r2.spotDiff} | ${gate2.reason}`);
  if (!quoteOk(r2)) throw new Error(`HL_QUOTE_BAD_CONFIRM in=+$${r2.insideProfit} out=-$${r2.outsideLoss} BE=${(r2.breakeven * 100).toFixed(1)}% spotDiff=${r2.spotDiff} - sitting out`);
  hlCachedSetup = { offset, dur };
  log(`HL BOOK NOW: dur=${r2.durationLabel} off=+-${offset} BE=${(r2.breakeven * 100).toFixed(1)}%`);
  return { ...r2, gate: gate2 };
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
  const intId = Number(contractId); if (!Number.isInteger(intId)) return null;
  try {
    await connectDerivTradeWs();
    const sellRes = await derivTradeWsSend({ sell: intId, price: 0 });
    if (sellRes.error) return sellRes.error.code === 'ContractNotFound' ? { __alreadyClosed: true, __code: 'ContractNotFound' } : null;
    return sellRes.sell || sellRes;
  } catch (e) { log(`WS Sell FAILED: ${e.message}`); closeTradeWs('sell attempt failed'); return null; }
}
async function derivFetchOpenContractIds() {
  try { await connectDerivTradeWs(); const res = await derivTradeWsSend({ portfolio: 1 }); if (res?.error) return null; const contracts = res?.portfolio?.contracts || res?.portfolio || []; return Array.isArray(contracts) ? contracts.map((c) => Number(c?.contract_id || c?.id)).filter(Number.isInteger) : []; } catch { return null; }
}
async function derivFetchClosedInfo(contractId) {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ proposal_open_contract: 1, contract_id: Number(contractId) });
    const poc = res?.proposal_open_contract; if (!poc) return null;
    applyDerivRealPoc(poc);
    const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
    return { exitSpot: Number.isFinite(exitSpot) && exitSpot > 0 ? exitSpot : null, profit: Number.isFinite(Number(poc.profit)) ? Number(Number(poc.profit).toFixed(4)) : null, sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null, isSold: poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold' };
  } catch { return null; }
}
function getLivePnl() { return deriv.hl ? Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4)) : 0; }
function derivClearAfterTrade() {
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) { deriv.cooldownUntil = waitUntil; deriv.cooldownReason = 'WAIT20'; }
  log(`Keeping tick history (${deriv.priceHistory.length}) for gate - waiting 20s`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0, outcome = win ? 'WIN' : 'LOSS';
  const hlInfo = deriv.hl ? { duration: deriv.hl.durationLabel, offset: deriv.hl.offset, insideProfit: deriv.hl.insideProfit, outsideLoss: deriv.hl.outsideLoss, breakeven: deriv.hl.breakeven, spotDiff: deriv.hl.spotDiff, gate: deriv.hl.gate || null, higher: { contractId: deriv.hl.higher.contractId, type: deriv.hl.higher.type, barrier: deriv.hl.higher.barrier, payout: deriv.hl.higher.payout, profit: deriv.hl.higher.profit, entrySpot: deriv.hl.higher.entrySpot, exitSpot: deriv.hl.higher.exitSpot }, lower: { contractId: deriv.hl.lower.contractId, type: deriv.hl.lower.type, barrier: deriv.hl.lower.barrier, payout: deriv.hl.lower.payout, profit: deriv.hl.lower.profit, entrySpot: deriv.hl.lower.entrySpot, exitSpot: deriv.hl.lower.exitSpot }, inside: pnl > 0 } : null;
  const contractId = deriv.currentContractId, entryPrice = deriv.entryPrice;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (!deriv.gateStats) deriv.gateStats = { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 };
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; deriv.gateStats.inside += 1; }
  else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; deriv.gateStats.outside += 1; }
  const movement = { peakPnl: Math.max(0, deriv.tradePeakPnl ?? 0), fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: Math.min(0, deriv.tradeLowestPnl ?? 0), steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice, hl: hlInfo, gateStats: { ...deriv.gateStats } };
  deriv.lastResult = { type: 'HL_OVERLAP', pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} HL_OVERLAP ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: $${deriv.sessionPnl} | Gate booked:${deriv.gateStats.booked} inside:${deriv.gateStats.inside} outside:${deriv.gateStats.outside} sitOut:${deriv.gateStats.sitOut}`);
  if (hlInfo) log(`HL MOVEMENT: H profit $${hlInfo.higher.profit} L profit $${hlInfo.lower.profit} | Inside=${hlInfo.inside} | Expected in +$${hlInfo.insideProfit} out -$${hlInfo.outsideLoss} BE ${(hlInfo.breakeven * 100).toFixed(1)}% | ${hlInfo.gate?.reason || ''}`);
  derivClearAfterTrade();
  const blocked = sessionBlocked();
  if (blocked) log(`SESSION STOP: ${blocked} | Pause till next 2h session`);
  resetTradeState();
  await deps.saveDerivToDb();
}
async function checkHLExit(currentPrice) {
  if (!deriv.inTrade || !deriv.hl || derivClosing) return;
  deriv.tradeTickCount = (deriv.tradeTickCount || 0) + 1;
  if (currentPrice) { if (deriv.tradePeakPrice === null || currentPrice > deriv.tradePeakPrice) deriv.tradePeakPrice = currentPrice; if (deriv.tradeLowPrice === null || currentPrice < deriv.tradeLowPrice) deriv.tradeLowPrice = currentPrice; deriv.lastTradePrice = currentPrice; }
  const elapsedMs = deriv.tradeStartedAt ? Date.now() - deriv.tradeStartedAt : 0;
  const expectedMs = deriv.hl.durationMs || 60000;
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold) && elapsedMs > expectedMs + 30000) { log(`HL OVERDUE ${Math.round(elapsedMs / 1000)}s - polling both legs`); await derivFetchClosedInfo(deriv.hl.higher.contractId); await sleep(200); await derivFetchClosedInfo(deriv.hl.lower.contractId); }
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold)) {
    if (elapsedMs > expectedMs + 120000) { derivClosing = true; const pnlForce = getLivePnl(); log(`HL FORCE SETTLE PnL $${pnlForce}`); await derivSettleTrade({ pnl: pnlForce, exitReason: 'HL_FORCE_CLEARED_TIMEOUT', exitPrice: deriv.derivExitSpot || currentPrice || deriv.entryPrice, dbTradeId: deriv._dbTradeId, balanceBefore: deriv.balance, balanceAfter: await derivFetchBalance() }); }
    return;
  }
  derivClosing = true;
  const pnl = Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
  await derivSettleTrade({ pnl, exitReason: pnl > 0 ? 'HL_INSIDE_BOTH_WIN' : 'HL_OUTSIDE_ONE_WIN', exitPrice: deriv.hl.higher.exitSpot || deriv.hl.lower.exitSpot || deriv.derivExitSpot || currentPrice || deriv.entryPrice, dbTradeId: deriv._dbTradeId, balanceBefore: deriv.balance, balanceAfter: await derivFetchBalance() });
}
export async function derivPlaceTrade(a, b, c) {
  const tickPrice = typeof a === 'number' ? a : b;
  const entryKind = typeof a === 'number' ? (b || 'HL_OVERLAP') : (c || 'HL_OVERLAP');
  if (deriv.inTrade || deriv.hlScanning || derivClosing) return false;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return false;
  if (sessionBlocked()) return false;
  deriv.hlScanning = true;
  let boughtHigher = null;
  try {
    const balanceBefore = await derivFetchBalance();
    log(`HL CAREFUL SCAN+BOOK @ ${tickPrice} | 5t +-0.10 | $0.35/leg | Bal: ${balanceBefore ?? 'unknown'} | ${deriv.gate?.reason || ''}`);
    const best = await hlScanBest(tickPrice);
    deriv.inTrade = true; deriv.currentType = 'HL_OVERLAP'; deriv.entryPrice = tickPrice;
    deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = tickPrice;
    deriv.tradeStartedAt = Date.now(); deriv.tradeReason = 'HL_OVERLAP'; deriv.tradeMode = 'HL_WS';
    deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0;
    deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0;
    deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0;
    deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.derivExitSpot = null;
    deriv.lastEntryKind = entryKind; deriv.currentStake = 0.70;
    deriv.tradeRisk = { stakePerLeg: 0.35, duration: best.durationLabel, offset: best.offset, insideProfit: best.insideProfit, outsideLoss: best.outsideLoss, breakeven: best.breakeven, gate: best.gate };
    deriv.hl = { ...best, higher: { ...best.higher, contractId: null, profit: null, sold: false }, lower: { ...best.lower, contractId: null, profit: null, sold: false } };
    await deps.saveDerivToDb();
    boughtHigher = await hlBuyLeg(best.higher); deriv.hl.higher = boughtHigher;
    await sleep(150);
    deriv.hl.lower = await hlBuyLeg(best.lower);
    deriv.currentContractId = `${boughtHigher.contractId}/${deriv.hl.lower.contractId}`;
    deriv.hlScanning = false;
    await derivFetchClosedInfo(boughtHigher.contractId); await sleep(150); await derivFetchClosedInfo(deriv.hl.lower.contractId);
    const realEntry = deriv.hl.higher.entrySpot || deriv.hl.lower.entrySpot || tickPrice;
    const entryDiff = (deriv.hl.higher.entrySpot && deriv.hl.lower.entrySpot) ? Math.abs(deriv.hl.higher.entrySpot - deriv.hl.lower.entrySpot).toFixed(4) : 'unknown';
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry;
    deriv.tradesToday += 1;
    if (!deriv.gateStats) deriv.gateStats = { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 };
    deriv.gateStats.booked += 1;
    deriv._dbTradeId = await deps.insertDerivTrade({ tradeNumber: deriv.tradesToday, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: getSymbol(), type: 'HL_OVERLAP', stake: 0.70, entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
    log(`Bought HL_OVERLAP H ${boughtHigher.contractId} L ${deriv.hl.lower.contractId} | Entry ${realEntry} entryDiff=${entryDiff} | Tunnel (${(realEntry - best.offset).toFixed(2)}, ${(realEntry + best.offset).toFixed(2)}) | In +$${best.insideProfit} Out -$${best.outsideLoss} BE ${(best.breakeven * 100).toFixed(1)}%`);
    await deps.saveDerivToDb();
    return true;
  } catch (e) {
    log(`HL Trade fail - NO FALLBACK: ${e.message}`);
    if (boughtHigher && !deriv.hl?.lower?.contractId) { log(`HL Emergency sell naked Higher ${boughtHigher.contractId}`); await derivWsSell(boughtHigher.contractId); }
    resetTradeState();
    deriv.cooldownUntil = Date.now() + (/HL_NOT_OFFERED/.test(e.message) ? 3600000 : /HL_QUOTE_BAD|HL_GATE_LOST/.test(e.message) ? 5000 : 30000);
    deriv.cooldownReason = 'WAIT20';
    try { await deps.saveDerivToDb(); } catch {}
    return false;
  } finally { deriv.hlScanning = false; }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now();
  deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) await freshStartOnDeploy();
  resetSessionIfNeeded();
  if (deriv.inTrade) { await checkHLExit(price); return; }
  if (deriv.hlScanning) return;
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) return;
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) { deriv.cooldownUntil = null; deriv.cooldownReason = null; await deps.saveDerivToDb(); }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  const blocked = sessionBlocked();
  if (blocked) { deriv.lastSignal = `SESSION STOP ${blocked} | Session $${deriv.sessionPnl}`; return; }
  const gate = hlChartGate(deriv.priceHistory, price);
  deriv.gate = gate;
  if (!deriv.gateStats) deriv.gateStats = { pass: 0, sitOut: 0, booked: 0, inside: 0, outside: 0 };
  deriv.lastSignal = `V26.3 CAREFUL ${price} | ${gate.reason} | Session $${deriv.sessionPnl}`;
  if (!gate.ok) {
    deriv.gateStats.sitOut += 1;
    if (Date.now() - lastGateLogAt > 30000) { lastGateLogAt = Date.now(); log(`${gate.reason} | range20=${gate.range20} range10=${gate.range10} jump=${gate.lastJump} maxJump=${gate.maxJump10} trend10=${gate.trend10} insideEst=${gate.insideEst} | sitOut=${deriv.gateStats.sitOut} booked=${deriv.gateStats.booked}`); }
    return;
  }
  deriv.gateStats.pass += 1;
  log(gate.reason);
  await derivPlaceTrade(price, 'HL_OVERLAP_CAREFUL');
}