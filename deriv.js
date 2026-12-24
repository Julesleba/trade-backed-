// ==========================================
// deriv.js - V15.3-SNAPBACK-SLOPE - Tiny Snapback / Fade - cryETHUSD - ETH 24/7
// FLIPPED from V15.0 - SAME process, OPPOSITE bet:
// V15.0 (Trend): Price > EMA + Breakout UP = MULTUP | Price < EMA + Breakout DOWN = MULTDOWN
// V15.3 (Fade): Price jumped UP too far too fast + tick back + EMA flat = MULTDOWN | Price dropped DOWN too far too fast + tick back + EMA flat = MULTUP
// Strategy in 5 steps:
// 1. VOLATILITY CHECK: Only trade if High-Low in last 15 ticks >= 0.06% (~$0.90). Sleep in dead/choppy hours.
// 2. SNAPBACK DISTANCE: Price at least 0.07% from EMA20 (~$1.06 at ETH $1515). Rubber band stretched.
// 3. EMA SLOPE BLOCK: EMA20 moved more than $0.75 in 20 ticks = trend strong, BLOCK fade against trend. EMA flat only.
// 4. SNAPBACK ENTRY ONLY (Breakout REMOVED):
//    A) Jump UP at least $0.75 in 5 ticks + 1 tick back DOWN at least $0.10 towards EMA + EMA not rising steep = MULTDOWN.
//    B) Drop DOWN at least $0.75 in 5 ticks + 1 tick back UP at least $0.10 towards EMA + EMA not falling steep = MULTUP.
// 5. FAST PROTECTION: Bot Stop -$0.10 ONLY (NO Deriv server SL). STEP LOCK from +$0.03, Step $0.03, Buffer $0.02. Wait 20s before re-enter. NO time stop, NO auto close.
// Config: Stake $5.00 x100 (env DERIV_STAKE overrides, live is $1.00), Daily +$3.00 / -$2.00, Session +$0.30 / -$0.50, 3 losses = 15m pause
// NEW: setDerivRisk({ stopLoss, lockAt, lockStep, lockBuffer }) - Admin buttons can change Stop Loss + Lock Profit live, defaults above. Saved to DB.
// UNTOUCHED from V15.2: MULT ONLY, OTP WS Proposal->Buy, sell=int, REAL PnL from POC, REAL Entry Spot, tradeLowestPnl + FULL movement saved, Fresh Start KEEPS records, CLEAR DAILY LIMIT 1234, SERVER-CLOSED + NO INFINITE RETRY, PORTFOLIO NULL FIX, Balance Fix, sold_for fix
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
function maskToken(t) { const s = String(t || ''); if (s.length <= 8) return 'pat_****'; return `pat_****${s.slice(-4)}`; }

export const DERIV_DEFAULTS = {
  SYMBOL: 'cryETHUSD',
  FALLBACK_SYMBOL: 'R_100',
  STAKE: Math.max(Number(process.env.DERIV_STAKE || 5.00), 1.00),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 100),
  STREAK: 3,
  EMA_PERIOD: 20,
  VOLATILITY_TICKS: 15,
  VOLATILITY_MIN_PCT: Number(process.env.DERIV_VOL_MIN_PCT || 0.06),
  SNAPBACK_DIST_PCT: Number(process.env.DERIV_SNAPBACK_DIST_PCT || 0.07),
  SNAPBACK_JUMP_TICKS: 5,
  SNAPBACK_JUMP_MIN: Number(process.env.DERIV_SNAPBACK_JUMP_MIN || 0.75),
  SNAPBACK_TICKBACK_MIN: Number(process.env.DERIV_SNAPBACK_TICKBACK_MIN || 0.10),
  EMA_SLOPE_TICKS: 20,
  EMA_SLOPE_MAX: Number(process.env.DERIV_EMA_SLOPE_MAX || 0.75),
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
// ---- V15.3-SNAPBACK-SLOPE - LIVE RISK CONFIG - Admin buttons change these, defaults above ----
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
  log(`ADMIN RISK UPDATED: Stop Loss $${prev.stopLoss} -> $${DERIV_DEFAULTS.STOP_LOSS} | Lock Profit $${prev.lockAt} -> $${DERIV_DEFAULTS.LOCK_AT} | Step $${DERIV_DEFAULTS.LOCK_STEP} | Buffer $${DERIV_DEFAULTS.LOCK_BUFFER} | Applies to NEXT trades, open trade keeps old Stop/Lock`);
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
    const rest = prices.slice(DERIV_DEFAULTS.EMA_PERIOD);
    for (const p of rest) ema = p * k + ema * (1 - k);
    return Number(ema.toFixed(4));
  }
  const last = prices[prices.length - 1];
  return Number((last * k + ema * (1 - k)).toFixed(4));
}
function updateEMA20(price) {
  if (deriv.ema20 === null || deriv.ema20 === undefined) {
    if (deriv.priceHistory.length >= DERIV_DEFAULTS.EMA_PERIOD) {
      deriv.ema20 = calcDerivEMA20(deriv.priceHistory, null);
    }
  } else {
    deriv.ema20 = calcDerivEMA20([price], deriv.ema20);
  }
  deriv.ema20Value = deriv.ema20;
  if (deriv.ema20 !== null && deriv.ema20 !== undefined) {
    if (!Array.isArray(deriv.emaHistory)) deriv.emaHistory = [];
    deriv.emaHistory.push(deriv.ema20); if (deriv.emaHistory.length > 200) deriv.emaHistory.shift();
    deriv.emaSlope = deriv.emaHistory.length > DERIV_DEFAULTS.EMA_SLOPE_TICKS ? Number((deriv.ema20 - deriv.emaHistory[deriv.emaHistory.length - 1 - DERIV_DEFAULTS.EMA_SLOPE_TICKS]).toFixed(4)) : null;
  }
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
export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.emaHistory = []; deriv.emaSlope = null; deriv.ema20 = null; deriv.ema20Value = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) { deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; }
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Multiplier: x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS} | Stop -$${DERIV_DEFAULTS.STOP_LOSS} | Lock $${DERIV_DEFAULTS.LOCK_AT} / Step $${DERIV_DEFAULTS.LOCK_STEP} / Buffer $${DERIV_DEFAULTS.LOCK_BUFFER}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code entered`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.emaHistory = []; deriv.emaSlope = null; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  if (!deriv.inTrade) { deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.tradePeakPnl = 0; deriv.tradeLowestPnl = 0; deriv.tradeStepHistory = []; deriv.tradeFallFromPeak = 0; }
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Code 1234 accepted | Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET to $0 | Looks like new day started | Journal KEPT | Ready to trade MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} Stake $${DERIV_DEFAULTS.STAKE} | Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY | STEP LOCK $${DERIV_DEFAULTS.LOCK_AT} / Step $${DERIV_DEFAULTS.LOCK_STEP} / Buffer $${DERIV_DEFAULTS.LOCK_BUFFER}`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
async function freshStartOnDeploy() {
  if (bootFreshDone) return;
  bootFreshDone = true;
  log(`V15.3-SNAPBACK-SLOPE FRESH START ON DEPLOY: Closing ALL open trades, KEEPING records (no wipe) - starting NOW`);
  try {
    const openIdsRaw = await derivFetchOpenContractIds();
    const openIds = openIdsRaw || [];
    log(`V15.3-SNAPBACK-SLOPE FRESH START: Found ${openIds.length} open contract(s) in Deriv portfolio: ${openIds.join(', ') || 'none'}`);
    for (const id of openIds) {
      const balBefore = await derivFetchBalance();
      const sold = await derivWsSell(id);
      await new Promise((r) => setTimeout(r, 4000));
      const balAfter = await derivFetchBalance();
      const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
      log(`V15.3-SNAPBACK-SLOPE FRESH START: Closed orphan contract ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted in today's PnL)`);
    }
  } catch (e) { log(`V15.3-SNAPBACK-SLOPE FRESH START: Close-all failed (non-fatal): ${e.message}`); }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
  derivClosing = false; deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.emaHistory = []; deriv.emaSlope = null; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
  log(`V15.3-SNAPBACK-SLOPE FRESH START DONE: KEPT records - Daily PnL $${prevDaily} Trades ${prevTrades} NOT wiped. Session ${deriv.sessionEndsAt} | Ready V15.3 Tiny Snapback + EMA Slope x${DERIV_DEFAULTS.MULTIPLIER} Stake $${DERIV_DEFAULTS.STAKE} | Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY | STEP LOCK $${DERIV_DEFAULTS.LOCK_AT} / $${DERIV_DEFAULTS.LOCK_STEP} / $${DERIV_DEFAULTS.LOCK_BUFFER} | REAL PnL | Symbol ${getSymbol()} Vol 0.06% / 15 ticks + EMA20 Dist ${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% Jump $${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN}/5ticks TickBack $${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN} SlopeMax $${DERIV_DEFAULTS.EMA_SLOPE_MAX}/${DERIV_DEFAULTS.EMA_SLOPE_TICKS}ticks`);
  try { await deps.saveDerivToDb(); } catch {}
}
let derivPublicWs = null; let derivPublicReconnect = null; let publicSymbolDiscovered = false;
export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL} (no auth, no AppID)`);
  try { derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL); } catch (e) { log('Public WS create fail: ' + e.message); schedulePublicReconnect(); return; }
  derivPublicWs.on('open', () => {
    log(`Public WS open - asking active_symbols first (to discover real ETH code)`);
    try { derivPublicWs.send(JSON.stringify({ active_symbols: 'brief', req_id: 2 })); } catch (e) { log('active_symbols fail: ' + e.message); }
    if (derivPublicWs._keepalive) clearInterval(derivPublicWs._keepalive);
    derivPublicWs._keepalive = setInterval(() => { try { if (derivPublicWs && derivPublicWs.readyState === WebSocket.OPEN) { derivPublicWs.send(JSON.stringify({ ping: 1, req_id: 999 })); try { derivPublicWs.ping(); } catch {} } } catch {} }, 25000);
  });
  derivPublicWs.on('message', async (data) => {
    let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'active_symbols' && msg.active_symbols) {
      const raw = msg.active_symbols;
      const list = raw.map((s) => { if (typeof s === 'string') return s; return s.symbol || s.underlying_symbol || s.underlying || s.name || s.display_name || ''; }).filter(Boolean);
      const ethCandidates = list.filter((s) => String(s).toUpperCase().includes('ETH'));
      if (!publicSymbolDiscovered) {
        publicSymbolDiscovered = true;
        if (list.includes('cryETHUSD')) { resolvedSymbol = 'cryETHUSD'; log(`AUTO-DISCOVER: cryETHUSD found - trading ETH`); }
        else if (list.includes('ETHUSD')) { resolvedSymbol = 'ETHUSD'; log(`AUTO-DISCOVER: ETHUSD found - trading ETH`); }
        else if (ethCandidates.length > 0) { resolvedSymbol = ethCandidates[0]; log(`AUTO-DISCOVER: using first ETH ${resolvedSymbol}`); }
        else { resolvedSymbol = DERIV_DEFAULTS.FALLBACK_SYMBOL; log(`NO ETH in Options active_symbols - FALLBACK to R_100`); }
        try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch (e) { log('Subscribe fail: ' + e.message); }
      }
      return;
    }
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || getSymbol(); if (sym !== getSymbol()) return;
      const price = Number(msg.tick.quote); if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1; deriv.lastPollAt = Date.now(); deriv.lastPollError = null; deriv.connected = true; await onDerivPrice(price);
    }
    if (msg.error) {
      log(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
      if (!publicSymbolDiscovered) { publicSymbolDiscovered = true; resolvedSymbol = 'cryETHUSD'; try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch {} }
    }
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
          deriv.serverClosedInfo = { contractId: pocId, profit: Number.isFinite(Number(poc.profit)) ? Number(poc.profit) : null, sellPrice: Number.isFinite(Number(poc.sell_price)) ? Number(poc.sell_price) : null, at: Date.now() };
          log(`SERVER-CLOSED DETECTED: Contract ${pocId} is_sold=1 | Deriv profit $${deriv.serverClosedInfo.profit}`);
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
async function derivWsProposalBuyMult(contractType, tickPrice) {
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') throw new Error(`MULT ONLY: Invalid ${contractType}`);
  log(`--- WS PROPOSAL->BUY MULT ONLY | Type=${contractType} | ${getSymbol()} @ ${tickPrice} | NO CALL/PUT ---`);
  await connectDerivTradeWs();
  const stakeForMult = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  const proposalPayload = { proposal: 1, amount: stakeForMult, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', underlying_symbol: getSymbol(), multiplier: DERIV_DEFAULTS.MULTIPLIER };
  log(`WS Proposal SEND: amount=${stakeForMult} contract_type=${contractType} underlying_symbol=${getSymbol()} multiplier=${DERIV_DEFAULTS.MULTIPLIER} NO Deriv server SL - Bot SL -$${DERIV_DEFAULTS.STOP_LOSS} only`);
  const proposalRes = await derivTradeWsSend(proposalPayload);
  if (proposalRes.error) throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  const proposalId = proposalRes.proposal?.id; if (!proposalId) throw new Error(`Proposal failed: no proposal id`);
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: stakeForMult });
  if (buyRes.error) throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId; if (!contractId) throw new Error(`Buy failed: no contract_id`);
  log(`WS Buy OK: Contract ${contractId} | Type ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} Stake $${stakeForMult}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8888 })); } catch {}
  return { contractId: Number(contractId), buyData: buyRes.buy, appId: String(DERIV_APP_ID), proposalId, stake: stakeForMult };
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
function calcLivePnl(currentPrice) {
  if (!deriv.entryPrice || !deriv.currentType) return 0;
  const entry = Number(deriv.entryPrice); const stake = Number(deriv.currentStake || DERIV_DEFAULTS.STAKE); const mult = Number(DERIV_DEFAULTS.MULTIPLIER);
  let pnl = 0;
  if (deriv.currentType === 'MULTUP') pnl = stake * mult * ((currentPrice - entry) / entry);
  else if (deriv.currentType === 'MULTDOWN') pnl = stake * mult * ((entry - currentPrice) / entry);
  if (pnl < -stake) pnl = -stake;
  return Number(pnl.toFixed(4));
}
function getLivePnl(currentPrice) {
  if (deriv.derivRealPnl !== null && deriv.derivRealPnlAt && (Date.now() - deriv.derivRealPnlAt) < 3000 && Number.isFinite(Number(deriv.derivRealPnl))) return Number(Number(deriv.derivRealPnl).toFixed(4));
  return calcLivePnl(currentPrice);
}
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.emaHistory = []; deriv.emaSlope = null; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) deriv.cooldownUntil = waitUntil;
  log(`Cleared tick history after trade - waiting 20s before scanning again`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const contractId = deriv.currentContractId;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = { peakPnl: deriv.tradePeakPnl ?? deriv.peakPnl, fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: deriv.tradeLowestPnl ?? 0, steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice };
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} ${contractType} MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl}`);
  log(`TRADE MOVEMENT: Entry ${entryPrice} | High ${deriv.tradePeakPrice} | Low ${deriv.tradeLowPrice} | Exit ${exitPrice} | Ticks ${deriv.tradeTickCount || 0} | Time ${durSec}s | Lowest $${deriv.tradeLowestPnl || 0} | Peak $${deriv.tradePeakPnl || 0} | Fell $${deriv.tradeFallFromPeak || 0} | Steps: ${(deriv.tradeStepHistory || []).map(s => '$' + s.toFixed(2)).join(' -> ') || 'none'} | Sold by: ${exitReason} | EntryKind: ${deriv.lastEntryKind || '-'}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit - PAUSED until next 2h session`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit - PAUSED until next 2h session`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit - STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit - STOPPED for today`); }
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
  derivClosing = false;
  await deps.saveDerivToDb();
}
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) return;
  if (derivClosing) return;
  derivClosing = true;
  const contractId = deriv.currentContractId; const contractType = deriv.currentType; const entryPrice = deriv.entryPrice;
  const balanceBefore = await derivFetchBalance();
  log(`Closing ${contractType} Contract ${contractId} | Reason ${exitReason} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal before ${balanceBefore}`);
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(contractId)) {
    const serverPnl = Number.isFinite(Number(deriv.serverClosedInfo.profit)) ? Number(Number(deriv.serverClosedInfo.profit).toFixed(4)) : getLivePnl(exitPrice);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: serverPnl, exitReason: exitReason + '_SERVER_CLOSED', exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  try {
    const openIds = await derivFetchOpenContractIds();
    if (openIds !== null && !openIds.includes(Number(contractId))) {
      const pnlAlready = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await new Promise((r) => setTimeout(r, 1000));
      const balanceAfter = await derivFetchBalance();
      await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice, dbTradeId, balanceBefore, balanceAfter });
      return;
    }
  } catch (e) {}
  const sellData = await derivWsSell(contractId);
  if (sellData && sellData.__alreadyClosed) {
    const pnlAlready = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  if (!sellData) {
    deriv.closeRetryCount = (deriv.closeRetryCount || 0) + 1;
    if (deriv.closeRetryCount >= 2) {
      const pnlForce = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await derivSettleTrade({ pnl: pnlForce, exitReason: exitReason + '_FORCE_CLEARED_AFTER_RETRY', exitPrice, dbTradeId, balanceBefore, balanceAfter: deriv.balance });
      return;
    }
    derivClosing = false;
    setTimeout(async () => { if (deriv.inTrade && deriv.currentContractId === contractId) { await derivCloseTrade(exitReason + '_RETRY', deriv.lastPrice || exitPrice, dbTradeId); } }, 5000);
    return;
  }
  deriv.closeRetryCount = 0;
  await new Promise((r) => setTimeout(r, 800));
  const balanceAfter = await derivFetchBalance();
  let pnl = null;
  const sellObj = sellData || {};
  if (sellObj.sold_for !== undefined && sellObj.sold_for !== null && Number.isFinite(Number(sellObj.sold_for))) pnl = Number((Number(sellObj.sold_for) - Number(deriv.currentStake || DERIV_DEFAULTS.STAKE)).toFixed(4));
  else if (sellObj.profit !== undefined && sellObj.profit !== null && Number.isFinite(Number(sellObj.profit))) pnl = Number(Number(sellObj.profit).toFixed(4));
  else pnl = getLivePnl(exitPrice);
  if (pnl === null || !Number.isFinite(pnl)) pnl = getLivePnl(exitPrice);
  await derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter });
}
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) return;
  if (derivClosing) return;
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(deriv.currentContractId)) {
    await derivCloseTrade('SERVER_CLOSED', currentPrice, deriv._dbTradeId);
    return;
  }
  const livePnl = getLivePnl(currentPrice); deriv.livePnl = livePnl; if (livePnl > deriv.peakPnl) deriv.peakPnl = livePnl;
  deriv.tradeTickCount = (deriv.tradeTickCount || 0) + 1;
  if (deriv.tradePeakPrice === null || currentPrice > deriv.tradePeakPrice) deriv.tradePeakPrice = currentPrice;
  if (deriv.tradeLowPrice === null || currentPrice < deriv.tradeLowPrice) deriv.tradeLowPrice = currentPrice;
  if (livePnl > (deriv.tradePeakPnl || 0)) deriv.tradePeakPnl = livePnl;
  if (livePnl < (deriv.tradeLowestPnl ?? 0)) deriv.tradeLowestPnl = livePnl;
  deriv.tradeFallFromPeak = Number(((deriv.tradePeakPnl || 0) - livePnl).toFixed(4));
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) { log(`STOP LOSS hit: Live $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Entry ${deriv.entryPrice} -> Now ${currentPrice} | Closing ${deriv.currentType}`); await derivCloseTrade(`STOP_LOSS_-0.10`, currentPrice, deriv._dbTradeId); return; }
  if (deriv.peakPnl >= DERIV_DEFAULTS.LOCK_AT) {
    const step = DERIV_DEFAULTS.LOCK_STEP; const buffer = DERIV_DEFAULTS.LOCK_BUFFER;
    const newLock = Number((Math.floor((deriv.peakPnl + 1e-9) / step) * step - buffer).toFixed(4));
    if (deriv.stepLockLevel === null || newLock > deriv.stepLockLevel) {
      deriv.stepLockLevel = newLock;
      if (!deriv.lockArmed) deriv.lockArmed = true;
      if (!deriv.tradeStepHistory.includes(newLock)) deriv.tradeStepHistory.push(newLock);
      log(`STEP LOCK UPDATED: Peak $${deriv.peakPnl} -> Lock $${deriv.stepLockLevel} (step $${step} / buffer $${buffer})`);
    }
    if (livePnl <= deriv.stepLockLevel) { log(`STEP LOCK hit: Peak $${deriv.peakPnl} -> Live $${livePnl} <= Lock $${deriv.stepLockLevel} -> Closing ${deriv.currentType}`); await derivCloseTrade(`STEP_LOCK_${deriv.stepLockLevel.toFixed(2)}`, currentPrice, deriv._dbTradeId); return; }
  }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice, entryKind = 'UNKNOWN') {
  if (deriv.inTrade) return;
  if (derivClosing) return;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') return;
  deriv.inTrade = true; deriv.currentType = contractType; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = Date.now(); deriv.tradeReason = contractType; deriv.tradeMode = 'MULT_WS'; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; deriv.lastEntryKind = entryKind;
  deriv.currentStake = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    log(`${contractType === 'MULTUP' ? 'BUY UP (MULTUP x100)' : 'BUY DOWN (MULTDOWN x100)'} | EntryKind ${entryKind} | Stake $${deriv.currentStake} | x${DERIV_DEFAULTS.MULTIPLIER} | ${getSymbol()} @ ${tickPrice} | Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY | Lock $${DERIV_DEFAULTS.LOCK_AT} / Step $${DERIV_DEFAULTS.LOCK_STEP} / Buffer $${DERIV_DEFAULTS.LOCK_BUFFER} | Bal before: ${balanceBefore ?? 'unknown'}`);
    const bought = await derivWsProposalBuyMult(contractType, tickPrice);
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
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry; deriv.lastTradePrice = realEntry; deriv.currentContractId = bought.contractId; deriv.tradeMode = 'MULT_WS'; deriv.currentStake = bought.stake || deriv.currentStake; deriv.tradePeakPrice = realEntry; deriv.tradeLowPrice = realEntry;
    deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: getSymbol(), type: contractType, stake: deriv.currentStake, entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
    deriv._dbTradeId = dbTradeId;
    log(`Bought ${contractType} Contract ${deriv.currentContractId} | Tick ${tickPrice} | REAL Entry ${realEntry} | EntryKind ${entryKind} | Monitoring: Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY, STEP LOCK $${DERIV_DEFAULTS.LOCK_AT} / $${DERIV_DEFAULTS.LOCK_STEP} / $${DERIV_DEFAULTS.LOCK_BUFFER}`);
    await deps.saveDerivToDb();
  } catch (e) {
    log(`Trade fail MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} - NO FALLBACK: ${e.message}`);
    deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.cooldownUntil = Date.now() + 30 * 1000; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
    await deps.saveDerivToDb();
  }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  updateEMA20(price);
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) { await freshStartOnDeploy(); }
  resetSessionIfNeeded();
  if (!deriv.enabled || !deriv.isRunning || !deps.isSolRunning()) return;
  if (deriv.inTrade) { await checkMultipliersExit(price); return; }
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) { deriv.cooldownUntil = null; deriv.consecutiveLosses = 0; await deps.saveDerivToDb(); }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (deriv.dailyStoppedReason) return;
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return;
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return;
  if (deriv.sessionStoppedReason) { deriv.lastSignal = `Session ${deriv.sessionEndsAt} PAUSED: ${deriv.sessionStoppedReason} Session PnL $${deriv.sessionPnl} - waiting next session`; return; }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) return;
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) return;
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) return;
  if (deriv.priceHistory.length < 41 || !Array.isArray(deriv.emaHistory) || deriv.emaHistory.length <= DERIV_DEFAULTS.EMA_SLOPE_TICKS) { deriv.lastSignal = `Building history: ${deriv.priceHistory.length}/41 ticks EMAHist ${Array.isArray(deriv.emaHistory) ? deriv.emaHistory.length : 0}/21 - EMA20 + Slope 20 + Vol 15 need data`; return; }
  // 1. VOLATILITY GATE - High-Low last 15 ticks >= 0.06%
  const volPct = getVolatilityPct();
  if (volPct === null || volPct < DERIV_DEFAULTS.VOLATILITY_MIN_PCT) { deriv.lastSignal = `VOL GATE BLOCKED: Vol ${volPct !== null ? volPct.toFixed(4) + '%' : '-'} < ${DERIV_DEFAULTS.VOLATILITY_MIN_PCT}% in last 15 ticks - sleeping, no trade`; return; }
  // 2. EMA20 SNAPBACK DISTANCE - Above far = overbought -> DOWN, Below far = oversold -> UP
  const ema = deriv.ema20;
  if (ema === null || ema === undefined) { deriv.lastSignal = `EMA20 building - waiting`; return; }
  const dist = price - ema;
  const distPct = (dist / ema) * 100;
  const aboveFar = distPct >= DERIV_DEFAULTS.SNAPBACK_DIST_PCT;
  const belowFar = distPct <= -DERIV_DEFAULTS.SNAPBACK_DIST_PCT;
  // 3. EMA SLOPE BLOCK - EMA rising steep blocks DOWN fade, EMA falling steep blocks UP fade
  const emaSlope = deriv.emaSlope;
  if (emaSlope === null || emaSlope === undefined) { deriv.lastSignal = `EMA SLOPE building - waiting`; return; }
  const slopeUpSteep = emaSlope > DERIV_DEFAULTS.EMA_SLOPE_MAX;
  const slopeDownSteep = emaSlope < -DERIV_DEFAULTS.EMA_SLOPE_MAX;
  // 4. SNAPBACK JUMP + TICK BACK - jump measured in 5 ticks ending at previous tick, current tick is tick back
  const h7 = deriv.priceHistory.slice(-7);
  const prevPrice = h7[h7.length - 2];
  const jumpStart = h7[0];
  const jumpUp = prevPrice - jumpStart;
  const jumpDown = jumpStart - prevPrice;
  const tickBackDown = prevPrice - price;
  const tickBackUp = price - prevPrice;
  const snapDown = aboveFar && !slopeUpSteep && jumpUp >= DERIV_DEFAULTS.SNAPBACK_JUMP_MIN && tickBackDown >= DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN;
  const snapUp = belowFar && !slopeDownSteep && jumpDown >= DERIV_DEFAULTS.SNAPBACK_JUMP_MIN && tickBackUp >= DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN;
  if (snapDown) {
    const kind = 'SNAPBACK_DOWN';
    deriv.lastSignal = `${kind} | ${h7.map((p) => p.toFixed(2)).join(' -> ')} | Vol ${volPct.toFixed(4)}% | Price ${price.toFixed(2)} EMA20 ${ema.toFixed(2)} Dist ${distPct.toFixed(4)}% >= ${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% | Slope $${emaSlope.toFixed(2)}/20ticks <= $${DERIV_DEFAULTS.EMA_SLOPE_MAX} FLAT | JumpUp $${jumpUp.toFixed(2)}/5ticks >= $${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN} | TickBackDown $${tickBackDown.toFixed(2)} >= $${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN} -> SNAPBACK DOWN (MULTDOWN x${DERIV_DEFAULTS.MULTIPLIER} Stake $${DERIV_DEFAULTS.STAKE})`;
    await derivPlaceTrade('MULTDOWN', price, kind); return;
  }
  if (snapUp) {
    const kind = 'SNAPBACK_UP';
    deriv.lastSignal = `${kind} | ${h7.map((p) => p.toFixed(2)).join(' -> ')} | Vol ${volPct.toFixed(4)}% | Price ${price.toFixed(2)} EMA20 ${ema.toFixed(2)} Dist ${distPct.toFixed(4)}% <= -${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% | Slope $${emaSlope.toFixed(2)}/20ticks >= -$${DERIV_DEFAULTS.EMA_SLOPE_MAX} FLAT | JumpDown $${jumpDown.toFixed(2)}/5ticks >= $${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN} | TickBackUp $${tickBackUp.toFixed(2)} >= $${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN} -> SNAPBACK UP (MULTUP x${DERIV_DEFAULTS.MULTIPLIER} Stake $${DERIV_DEFAULTS.STAKE})`;
    await derivPlaceTrade('MULTUP', price, kind); return;
  }
  deriv.lastSignal = `WAIT SNAPBACK | Price ${price.toFixed(2)} EMA20 ${ema.toFixed(2)} Dist ${distPct.toFixed(4)}% need ${DERIV_DEFAULTS.SNAPBACK_DIST_PCT}% | Slope $${emaSlope.toFixed(2)}/20ticks max $${DERIV_DEFAULTS.EMA_SLOPE_MAX} ${slopeUpSteep ? 'STEEP UP BLOCK DOWN' : slopeDownSteep ? 'STEEP DOWN BLOCK UP' : 'FLAT OK'} | Vol ${volPct.toFixed(4)}% OK | Last7 ${h7.map((p) => p.toFixed(2)).join(' -> ')} | JumpUp $${jumpUp.toFixed(2)} JumpDown $${jumpDown.toFixed(2)} need $${DERIV_DEFAULTS.SNAPBACK_JUMP_MIN}/5ticks | TickBackDown $${tickBackDown.toFixed(2)} TickBackUp $${tickBackUp.toFixed(2)} need $${DERIV_DEFAULTS.SNAPBACK_TICKBACK_MIN} - No Snapback match`;
}