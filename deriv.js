// ==========================================
// deriv.js - V14.9.2 - cryETHUSD + TREND FOLLOW + ENTRY 0.04% + STOP -$0.08 + LOCK $0.03 / BUFFER $0.02 + x100 + ADMIN CLEAR DAILY LIMIT 1234
// Changes vs V14.9.1 ONLY:
// 1. STOP LOSS: 0.15 -> 0.08. All logs / exit reasons -$0.15 -> -$0.08. With x100: -$0.08 = $1.25 ETH move.
// 2. NEW: clearDerivDailyLimit(code) - Admin button clears Daily/Session limit. Code hardcoded '1234'. Resets Daily PnL, Session PnL, Trades, Wins/Losses, Cooldown, Consecutive Losses, Stopped reasons. KEEPS journal in DB. Looks like new day started.
// 3. Version bump V14.9.1 -> V14.9.2
// UNTOUCHED: Everything else - SYMBOL cryETHUSD, TREND FOLLOW 3 up = MULTUP / 3 down = MULTDOWN, ENTRY 0.04%, LOCK $0.03 / STEP $0.03 / BUFFER $0.02, Sell Live <= Lock, REAL PnL, Lowest PnL, No wipe, Streak 3, MULT ONLY x100 Stake $1.00, OTP WS, sell=int, Session +$0.30/-$0.50, Daily +$0.50/-$1.00, Balance Fix, sold_for fix, SERVER-CLOSED + NO INFINITE RETRY, Hard cooldown guard.
// WARNING: If bot disconnects while in trade, trade can run to -$1.00 because Deriv has no SL.
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
function maskToken(t) { const s = String(t || ''); if (s.length <= 8) return 'pat_****'; return `pat_****${s.slice(-4)}`; }

export const DERIV_DEFAULTS = {
  SYMBOL: 'cryETHUSD',
  FALLBACK_SYMBOL: 'R_100',
  STAKE: Math.max(Number(process.env.DERIV_STAKE || 1.00), 1.00),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 100),
  STREAK: 3,
  EMA_PERIOD: 20,
  MIN_MOVE: 0.5,
  MIN_MOVE_PCT: 0.04,
  POST_TRADE_WAIT_MS: 15000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: 1.00,
  DAILY_PROFIT: 0.50,
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
  STOP_LOSS: 0.08,
  LOCK_AT: 0.03,
  LOCK_ARM_ABOVE: 0.03,
  LOCK_STEP: 0.03,
  LOCK_BUFFER: 0.02,
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};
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
  consecutiveLosses: 0, dailyPnl: 0, currentDate: '', cooldownUntil: null, lastResult: null, lastTickAt: null,
  lastSignal: null, lastPollAt: null, lastPollError: null, pollCount: 0, dailyStoppedReason: null,
  sessionId: '', sessionPnl: 0, sessionTrades: 0, sessionWins: 0, sessionLosses: 0, sessionStoppedReason: null,
  sessionEndsAt: null, entryPrice: null, livePnl: 0, peakPnl: 0, adverseCount: 0, lastTradePrice: null,
  tradeStartedAt: null, tradeReason: null, tradeMode: null,
  lastBalanceError: null, lastBalanceAt: null,
  lockArmed: false,
  stepLockLevel: null,
  serverClosedInfo: null,
  closeRetryCount: 0,
  tradePeakPrice: null, tradeLowPrice: null, tradeTickCount: 0,
  tradePeakPnl: 0, tradeFallFromPeak: 0, tradeStepHistory: [],
  tradeLowestPnl: 0,
  derivRealPnl: null,
  derivRealPnlAt: null,
  derivEntrySpot: null,
};
let derivClosing = false;
let bootFreshDone = false;
export function setDerivState(next) { deriv = { ...deriv, ...next }; }
export function getDerivState() { return deriv; }
export function calcDerivEMA20(prices, prevEma) { return null; }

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
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) { deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null; }
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Multiplier: x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}
// ==========================================
// V14.9.2 - ADMIN CLEAR DAILY LIMIT
// Code hardcoded 1234 as requested. No env.
// Clears Daily/Session limit so it looks like new day started.
// KEEPS journal trades in DB - does NOT delete history.
// If a trade is open, it does NOT close it, it only clears limits/counters.
// ==========================================
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') {
    log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code entered`);
    return { ok: false, error: 'WRONG CODE' };
  }
  const prevDaily = deriv.dailyPnl;
  const prevTrades = deriv.tradesToday;
  const prevSession = deriv.sessionPnl;
  const prevDailyReason = deriv.dailyStoppedReason;
  const prevSessionReason = deriv.sessionStoppedReason;
  deriv.dailyPnl = 0;
  deriv.sessionPnl = 0;
  deriv.tradesToday = 0;
  deriv.winsToday = 0;
  deriv.lossesToday = 0;
  deriv.sessionTrades = 0;
  deriv.sessionWins = 0;
  deriv.sessionLosses = 0;
  deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null;
  deriv.dailyStoppedReason = null;
  deriv.sessionStoppedReason = null;
  deriv.priceHistory = [];
  deriv.ema20 = null;
  deriv.referencePrice = null;
  if (!deriv.inTrade) {
    deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0;
    deriv.lockArmed = false; deriv.stepLockLevel = null;
    deriv.tradePeakPnl = 0; deriv.tradeLowestPnl = 0;
    deriv.tradeStepHistory = []; deriv.tradeFallFromPeak = 0;
  }
  derivClosing = false;
  const info = getSessionInfo();
  deriv.sessionId = info.sessionId;
  deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Code 1234 accepted | Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} DailyReason ${prevDailyReason || '-'} SessionReason ${prevSessionReason || '-'} -> RESET to $0 | Looks like new day started | Ready to trade MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} Stake $1.00 | Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY | STEP LOCK $0.03 / Buffer $0.02`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - new day started' };
}
async function freshStartOnDeploy() {
  if (bootFreshDone) return;
  bootFreshDone = true;
  log(`V14.9.2 FRESH START ON DEPLOY: Closing ALL open trades, KEEPING records (no wipe) - starting NOW`);
  try {
    const openIdsRaw = await derivFetchOpenContractIds();
    const openIds = openIdsRaw || [];
    log(`V14.9.2 FRESH START: Found ${openIds.length} open contract(s) in Deriv portfolio: ${openIds.join(', ') || 'none'}`);
    for (const id of openIds) {
      const balBefore = await derivFetchBalance();
      const sold = await derivWsSell(id);
      await new Promise((r) => setTimeout(r, 4000));
      const balAfter = await derivFetchBalance();
      const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
      log(`V14.9.2 FRESH START: Closed orphan contract ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN - balance fetch failed: ' + (deriv.lastBalanceError || '?')} (not counted in today's PnL)`);
    }
    if (deriv.inTrade && deriv.currentContractId && !openIds.includes(Number(deriv.currentContractId))) {
      log(`V14.9.2 FRESH START: Saved inTrade contract ${deriv.currentContractId} NOT in portfolio - already closed by Deriv, clearing inTrade without sell`);
    }
  } catch (e) { log(`V14.9.2 FRESH START: Close-all failed (non-fatal, will still clear trade state): ${e.message}`); }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
  derivClosing = false;
  deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.referencePrice = null;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
  log(`V14.9.2 FRESH START DONE: KEPT records - Daily PnL $${prevDaily} Trades ${prevTrades} NOT wiped. Cleared only: open trade + cooldown + stops. Session ${deriv.sessionEndsAt} | Ready to trade MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} Stake $1.00 | Bot Stop -$0.08 ONLY (NO Deriv server SL) | STEP LOCK $0.03 / Buffer $0.02 | REAL PnL from Deriv | Symbol ${getSymbol()} Entry 0.04% TREND FOLLOW`);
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
      const list = raw.map((s) => {
        if (typeof s === 'string') return s;
        return s.symbol || s.underlying_symbol || s.underlying || s.name || s.display_name || '';
      }).filter(Boolean);
      log(`ACTIVE_SYMBOLS: got ${raw.length} raw, ${list.length} parsed | Sample: ${JSON.stringify(raw.slice(0, 2)).slice(0, 500)}`);
      const ethCandidates = list.filter((s) => String(s).toUpperCase().includes('ETH'));
      log(`ACTIVE_SYMBOLS: ETH candidates: ${ethCandidates.join(', ') || 'NONE'}`);
      if (!publicSymbolDiscovered) {
        publicSymbolDiscovered = true;
        if (list.includes('cryETHUSD')) { resolvedSymbol = 'cryETHUSD'; log(`AUTO-DISCOVER: cryETHUSD found - trading ETH`); }
        else if (list.includes('ETHUSD')) { resolvedSymbol = 'ETHUSD'; log(`AUTO-DISCOVER: ETHUSD found - trading ETH`); }
        else if (ethCandidates.length > 0) { resolvedSymbol = ethCandidates[0]; log(`AUTO-DISCOVER: using first ETH ${resolvedSymbol} - trading ETH`); }
        else { resolvedSymbol = DERIV_DEFAULTS.FALLBACK_SYMBOL; log(`NO ETH in Options active_symbols - FALLBACK to R_100. Full list: ${list.join(', ')}`); }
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
      if (!publicSymbolDiscovered && String(msg.error.code).includes('InputValidation')) {
        publicSymbolDiscovered = true;
        resolvedSymbol = 'cryETHUSD';
        log(`active_symbols rejected, using default cryETHUSD directly, no discover`);
        try { derivPublicWs.send(JSON.stringify({ ticks: getSymbol(), subscribe: 1, req_id: 1 })); } catch {}
      }
    }
  });
  derivPublicWs.on('close', (code, reason) => {
    if (derivPublicWs && derivPublicWs._keepalive) { clearInterval(derivPublicWs._keepalive); derivPublicWs._keepalive = null; }
    deriv.connected = false; derivPublicWs = null; publicSymbolDiscovered = false; log(`Public WS closed code:${code} reason:${String(reason).slice(0, 100)} - reconnect in 10s`); schedulePublicReconnect(10000);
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
      lastErr = `HTTP 200 but no balance field in: ${text.slice(0, 200)}`;
    } catch (e) { lastErr = e.message; }
  }
  deriv.lastBalanceError = lastErr || 'Unknown balance fetch error';
  log(`DERIV BALANCE ERROR: ${deriv.lastBalanceError} | Account=${DERIV_ACCOUNT_ID} | Token masked=${maskToken(DERIV_TOKEN)}`);
  return null;
}
async function derivGetTradeWsUrlViaOtp() {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env for OTP');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env for OTP');
  if (!DERIV_APP_ID) throw new Error('Missing DERIV_APP_ID env for OTP - need UUID from developers.deriv.com');
  const otpUrl = `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}/otp`;
  const otpAppId = String(DERIV_APP_ID).trim();
  log(`OTP REQUEST: POST ${otpUrl} | Account=${DERIV_ACCOUNT_ID} | Deriv-App-ID header=${otpAppId} (UUID, NOT 1089) | Bearer token len=${DERIV_TOKEN.length} | Token masked=${maskToken(DERIV_TOKEN)} | Body empty`);
  const res = await fetch(otpUrl, { method: 'POST', headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': otpAppId, 'Content-Type': 'application/json' }, body: JSON.stringify({}), signal: AbortSignal.timeout(15000) });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch { data = {}; }
  log(`OTP RESP: HTTP ${res.status} | Body: ${text.slice(0, 800)}`);
  if (!res.ok) { const code = data?.errors?.[0]?.code || data?.error?.code || ''; const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300); throw new Error(`OTP HTTP ${res.status} ${code}: ${msg}`); }
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  const otpToken = data?.otp || data?.data?.otp || data?.token || null;
  if (!wsUrl) throw new Error(`OTP returned no WS URL: ${text.slice(0, 300)}`);
  log(`OTP OK: WS URL returned = ${wsUrl.split('?')[0]}?otp=**** | otp token present=${!!otpToken}`);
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
  if (!deriv.inTrade && pocId !== Number(deriv.currentContractId)) return;
  const profit = Number(poc.profit);
  if (Number.isFinite(profit)) {
    deriv.derivRealPnl = Number(profit.toFixed(4));
    deriv.derivRealPnlAt = Date.now();
    deriv.livePnl = deriv.derivRealPnl;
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
      log(`REAL ENTRY FIX: Tick entry ${deriv.entryPrice} -> Deriv entry_spot ${entrySpot} | Diff ${(entrySpot - Number(deriv.entryPrice || 0)).toFixed(2)}`);
      deriv.entryPrice = entrySpot;
    }
  }
}
async function connectDerivTradeWsViaUrl(wsUrl, appIdLabel, otpToken) {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsAppId = null; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const isOtpUrl = wsUrl.includes('otp=');
  log(`Trying Trade WS (OTP URL): ${wsUrl.split('?')[0]}?otp=**** | AppID label=${appIdLabel} | isOtpUrl=${isOtpUrl} - ${isOtpUrl ? 'SKIP authorize, OTP already auths' : 'will authorize'}`);
  derivTradeWsAppId = String(appIdLabel); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { reject(e); return; }
    derivTradeWs = ws;
    const timeout = setTimeout(() => { log(`Trade WS connect timeout AppID=${appIdLabel}`); reject(new Error('Trade WS connect timeout')); }, 15000);
    ws.on('open', async () => {
      if (isOtpUrl) { log(`Trade WS OPEN via OTP URL - SKIPPING authorize - going straight to proposal`); derivTradeWsAuthorized = true; deriv.loginid = DERIV_ACCOUNT_ID; clearTimeout(timeout); resolve(ws); return; }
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
        const pocId = Number(poc.contract_id);
        if (deriv.inTrade && pocId === Number(deriv.currentContractId)) applyDerivRealPoc(poc);
        const isSold = poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold';
        if (isSold && deriv.inTrade && pocId === Number(deriv.currentContractId)) {
          const profit = Number(poc.profit);
          const sellPrice = Number(poc.sell_price);
          deriv.serverClosedInfo = { contractId: pocId, profit: Number.isFinite(profit) ? profit : null, sellPrice: Number.isFinite(sellPrice) ? sellPrice : null, at: Date.now() };
          log(`SERVER-CLOSED DETECTED via proposal_open_contract: Contract ${pocId} is_sold=1 | Deriv profit $${deriv.serverClosedInfo.profit} | sell_price $${deriv.serverClosedInfo.sellPrice} | Will settle without sell attempt.`);
        }
        const reqIdPoc = msg.req_id;
        if (reqIdPoc && derivTradePending.has(reqIdPoc)) { const p = derivTradePending.get(reqIdPoc); derivTradePending.delete(reqIdPoc); clearTimeout(p.timer); p.resolve(msg); }
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code, reason) => { log(`Trade WS closed AppID=${appIdLabel} code:${code} reason:${String(reason).slice(0, 120)}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error AppID=${appIdLabel}: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try { const { wsUrl, otpToken } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID), otpToken); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID, null); }
}
async function derivWsProposalBuyMult(contractType, tickPrice) {
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') throw new Error(`MULT ONLY: Invalid ${contractType} - CALL/PUT not allowed`);
  log(`--- WS PROPOSAL->BUY MULT ONLY | Type=${contractType} | ${getSymbol()} @ ${tickPrice} | NO CALL/PUT fallback ---`);
  await connectDerivTradeWs();
  const stakeForMult = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  const proposalPayload = { proposal: 1, amount: stakeForMult, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', underlying_symbol: getSymbol(), multiplier: DERIV_DEFAULTS.MULTIPLIER };
  log(`WS Proposal SEND: amount=${stakeForMult} contract_type=${contractType} underlying_symbol=${getSymbol()} multiplier=${DERIV_DEFAULTS.MULTIPLIER} (x${DERIV_DEFAULTS.MULTIPLIER}) NO Deriv server SL - Bot SL -$0.08 only`);
  const proposalRes = await derivTradeWsSend(proposalPayload);
  if (proposalRes.error) throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  const proposalId = proposalRes.proposal?.id; if (!proposalId) throw new Error(`Proposal failed: no proposal id`);
  log(`WS Proposal OK: ${contractType} id=${proposalId} ask=$${proposalRes.proposal?.ask_price ?? stakeForMult} | Stake $${stakeForMult} x${DERIV_DEFAULTS.MULTIPLIER}`);
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: stakeForMult });
  if (buyRes.error) throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId; if (!contractId) throw new Error(`Buy failed: no contract_id`);
  log(`WS Buy OK: Contract ${contractId} (int ${Number(contractId)}) | Type ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} Stake $${stakeForMult} | Proposal ${proposalId} | MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER}`);
  try { derivTradeWs.send(JSON.stringify({ proposal_open_contract: 1, contract_id: Number(contractId), subscribe: 1, req_id: 8888 })); } catch {}
  return { contractId: Number(contractId), buyData: buyRes.buy, appId: String(DERIV_APP_ID), proposalId, stake: stakeForMult };
}
async function derivWsSell(contractId) {
  if (!contractId) return null;
  const intId = Number(contractId);
  if (!Number.isInteger(intId)) { log(`WS Sell FAIL: contractId ${contractId} not integer`); return null; }
  try {
    log(`WS Sell ATTEMPT: sell=${intId} (int, NOT string) price=0 (market) | MULT ONLY`);
    await connectDerivTradeWs();
    const sellRes = await derivTradeWsSend({ sell: intId, price: 0 });
    if (sellRes.error) {
      log(`WS Sell FAIL: ${sellRes.error.code} - ${sellRes.error.message} | Full: ${JSON.stringify(sellRes).slice(0, 300)}`);
      if (sellRes.error.code === 'ContractNotFound') return { __alreadyClosed: true, __code: 'ContractNotFound' };
      return null;
    }
    log(`WS Sell OK: Contract ${intId} | Result: ${JSON.stringify(sellRes.sell || sellRes).slice(0, 300)}`);
    return sellRes.sell || sellRes;
  } catch (e) { log(`WS Sell ATTEMPT FAILED: ${e.message}`); closeTradeWs(`sell attempt failed`); return null; }
}
async function derivFetchOpenContractIds() {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ portfolio: 1 });
    if (res?.error) { log(`Portfolio fetch: ${res.error.code} - ${res.error.message} (UNKNOWN - will try real sell, NOT assuming closed)`); return null; }
    const contracts = res?.portfolio?.contracts || res?.portfolio || [];
    const ids = [];
    if (Array.isArray(contracts)) { for (const c of contracts) { const id = c?.contract_id || c?.id; if (id && Number.isInteger(Number(id))) ids.push(Number(id)); } }
    return ids;
  } catch (e) { log(`Portfolio fetch failed: ${e.message} - UNKNOWN, will try real sell (NOT assuming closed)`); return null; }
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
  if (deriv.derivRealPnl !== null && deriv.derivRealPnlAt && (Date.now() - deriv.derivRealPnlAt) < 3000 && Number.isFinite(Number(deriv.derivRealPnl))) {
    return Number(Number(deriv.derivRealPnl).toFixed(4));
  }
  return calcLivePnl(currentPrice);
}
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.ema20 = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) deriv.cooldownUntil = waitUntil;
  log(`Cleared tick history after trade - waiting 15s before scanning again`);
}
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const contractId = deriv.currentContractId;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const durSec = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 0;
  const movement = { peakPnl: deriv.tradePeakPnl ?? deriv.peakPnl, fallFromPeak: deriv.tradeFallFromPeak, lowestPnl: deriv.tradeLowestPnl ?? 0, steps: [...(deriv.tradeStepHistory || [])], ticks: deriv.tradeTickCount || 0, timeSec: durSec, high: deriv.tradePeakPrice, low: deriv.tradeLowPrice };
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} ${contractType} MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl} Trades:${deriv.sessionTrades}`);
  log(`TRADE MOVEMENT: Entry ${entryPrice} | High ${deriv.tradePeakPrice} | Low ${deriv.tradeLowPrice} | Exit ${exitPrice} | Ticks ${deriv.tradeTickCount || 0} | Time ${durSec}s | Lowest PnL $${deriv.tradeLowestPnl || 0} | Peak PnL $${deriv.tradePeakPnl || 0} | Fell from peak $${deriv.tradeFallFromPeak || 0} | Steps hit: ${(deriv.tradeStepHistory || []).map(s => '$' + s.toFixed(2)).join(' -> ') || 'none'} | Sold by: ${exitReason}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit - PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit - PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit - STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit - STOPPED for today`); }
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
  derivClosing = false;
  await deps.saveDerivToDb();
}
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) return;
  if (derivClosing) { log(`Close already in progress for ${deriv.currentType} Contract ${deriv.currentContractId} - ignoring duplicate (${exitReason})`); return; }
  derivClosing = true;
  const contractId = deriv.currentContractId; const contractType = deriv.currentType; const entryPrice = deriv.entryPrice;
  const balanceBefore = await derivFetchBalance();
  log(`Closing ${contractType} Contract ${contractId} (int ${Number(contractId)}) MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} | Reason ${exitReason} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal before ${balanceBefore} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(contractId)) {
    const serverPnl = Number.isFinite(Number(deriv.serverClosedInfo.profit)) ? Number(Number(deriv.serverClosedInfo.profit).toFixed(4)) : getLivePnl(exitPrice);
    log(`Settling SERVER-CLOSED contract ${contractId} without sell | Deriv profit $${serverPnl} | Reason ${exitReason}_SERVER_CLOSED`);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: serverPnl, exitReason: exitReason + '_SERVER_CLOSED', exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  try {
    const openIds = await derivFetchOpenContractIds();
    if (openIds !== null && !openIds.includes(Number(contractId))) {
      log(`Portfolio check: Contract ${contractId} NOT in portfolio (${openIds.join(', ') || 'none'}) - already closed by Deriv server SL. Settling without sell, NO retry.`);
      const pnlAlready = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await new Promise((r) => setTimeout(r, 1000));
      const balanceAfter = await derivFetchBalance();
      await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice, dbTradeId, balanceBefore, balanceAfter });
      return;
    }
    if (openIds === null) { log(`Portfolio check UNKNOWN (fetch failed) - NOT assuming closed, will try real sell.`); }
  } catch (e) { log(`Portfolio pre-check failed (will still try sell once): ${e.message}`); }
  const sellData = await derivWsSell(contractId);
  if (sellData && sellData.__alreadyClosed) {
    log(`SELL: Contract ${contractId} ContractNotFound - already closed by Deriv. Settling, NOT retrying.`);
    const pnlAlready = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
    await new Promise((r) => setTimeout(r, 1000));
    const balanceAfter = await derivFetchBalance();
    await derivSettleTrade({ pnl: pnlAlready, exitReason: exitReason + '_ALREADY_CLOSED_BY_DERIV', exitPrice, dbTradeId, balanceBefore, balanceAfter });
    return;
  }
  if (!sellData) {
    deriv.closeRetryCount = (deriv.closeRetryCount || 0) + 1;
    if (deriv.closeRetryCount >= 2) {
      log(`SELL FAILED ${deriv.closeRetryCount}x for ${contractId} - MAX RETRIES reached. Force-clearing inTrade to avoid stuck loop. Settling with live estimate.`);
      const pnlForce = (deriv.derivRealPnl !== null && Number.isFinite(Number(deriv.derivRealPnl))) ? Number(Number(deriv.derivRealPnl).toFixed(4)) : getLivePnl(exitPrice);
      await derivSettleTrade({ pnl: pnlForce, exitReason: exitReason + '_FORCE_CLEARED_AFTER_RETRY', exitPrice, dbTradeId, balanceBefore, balanceAfter: deriv.balance });
      return;
    }
    log(`SELL FAILED for ${contractId} - retry ${deriv.closeRetryCount}/2 in 5s, keeping inTrade=true`);
    derivClosing = false;
    setTimeout(async () => { if (deriv.inTrade && deriv.currentContractId === contractId) { await derivCloseTrade(exitReason + '_RETRY', deriv.lastPrice || exitPrice, dbTradeId); } }, 5000);
    return;
  }
  deriv.closeRetryCount = 0;
  await new Promise((r) => setTimeout(r, 4000));
  const balanceAfter = await derivFetchBalance();
  log(`Close settle MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER}: Bal ${balanceBefore} -> ${balanceAfter} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
  let pnl = null;
  const sellObj = sellData || {};
  if (sellObj.sold_for !== undefined && sellObj.sold_for !== null && Number.isFinite(Number(sellObj.sold_for))) {
    pnl = Number((Number(sellObj.sold_for) - Number(deriv.currentStake || DERIV_DEFAULTS.STAKE)).toFixed(4));
    log(`PnL from WS Sell sold_for: sold_for $${sellObj.sold_for} - stake $${deriv.currentStake} = $${pnl}`);
  } else if (sellObj.profit !== undefined && sellObj.profit !== null && Number.isFinite(Number(sellObj.profit))) {
    pnl = Number(Number(sellObj.profit).toFixed(4));
    log(`PnL from WS Sell profit: $${pnl}`);
  } else {
    pnl = getLivePnl(exitPrice);
    log(`PnL from live estimate (sell had no sold_for/profit): $${pnl} | SellData: ${JSON.stringify(sellData).slice(0, 300)} | BalErr: ${deriv.lastBalanceError || 'none'}`);
  }
  if (pnl === null || !Number.isFinite(pnl)) pnl = getLivePnl(exitPrice);
  await derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter });
}
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) return;
  if (derivClosing) return;
  if (deriv.serverClosedInfo && Number(deriv.serverClosedInfo.contractId) === Number(deriv.currentContractId)) {
    log(`Server-closed detected on tick: Contract ${deriv.currentContractId} already sold by Deriv | Profit $${deriv.serverClosedInfo.profit} | Settling now.`);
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
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) { log(`STOP LOSS hit: Live PnL $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Entry ${deriv.entryPrice} -> Now ${currentPrice} | Closing ${deriv.currentType} MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} | REAL PnL`); await derivCloseTrade('STOP_LOSS_-0.08', currentPrice, deriv._dbTradeId); return; }
  if (deriv.peakPnl >= DERIV_DEFAULTS.LOCK_AT) {
    const step = DERIV_DEFAULTS.LOCK_STEP;
    const buffer = DERIV_DEFAULTS.LOCK_BUFFER;
    const newLock = Number((Math.floor((deriv.peakPnl + 1e-9) / step) * step - buffer).toFixed(4));
    if (deriv.stepLockLevel === null || newLock > deriv.stepLockLevel) {
      deriv.stepLockLevel = newLock;
      if (!deriv.lockArmed) { deriv.lockArmed = true; }
      if (!deriv.tradeStepHistory.includes(newLock)) deriv.tradeStepHistory.push(newLock);
      log(`STEP LOCK UPDATED: Peak $${deriv.peakPnl} -> Lock $${deriv.stepLockLevel} (step $${step} / buffer $${buffer}) - Will sell if Live <= $${deriv.stepLockLevel} | REAL PnL`);
    }
    if (livePnl <= deriv.stepLockLevel) {
      log(`STEP LOCK hit: Peak $${deriv.peakPnl} -> Live $${livePnl} <= Lock $${deriv.stepLockLevel} -> Closing ${deriv.currentType} | MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} | STEP LOCK WIN | REAL PnL`);
      await derivCloseTrade(`STEP_LOCK_${deriv.stepLockLevel.toFixed(2)}`, currentPrice, deriv._dbTradeId); return;
    }
  }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) return;
  if (derivClosing) return;
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) { log(`COOLDOWN GUARD: Blocked ${contractType} - cooldown until ${new Date(deriv.cooldownUntil).toLocaleTimeString('en-GB')}`); return; }
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') { log(`MULT ONLY REJECT: ${contractType} - CALL/PUT not allowed. Skipping.`); return; }
  deriv.inTrade = true; deriv.currentType = contractType; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = Date.now(); deriv.tradeReason = contractType; deriv.tradeMode = 'MULT_WS'; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.tradePeakPrice = tickPrice; deriv.tradeLowPrice = tickPrice; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
  deriv.currentStake = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    const label = contractType === 'MULTUP' ? 'BUY UP (MULTUP x100) MULT ONLY' : 'BUY DOWN (MULTDOWN x100) MULT ONLY';
    log(`${label} | Stake $${deriv.currentStake} | Multiplier x${DERIV_DEFAULTS.MULTIPLIER} | ${getSymbol()} @ ${tickPrice} | Bot Stop -$${DERIV_DEFAULTS.STOP_LOSS} ONLY (NO Deriv server SL) | STEP LOCK $0.03 / Buffer $0.02 (from $0.03) | OTP WS Proposal->Buy MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} | Bal before: ${balanceBefore ?? 'unknown'} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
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
    } catch (e) { log(`REAL ENTRY fetch failed (will use tickPrice as fallback): ${e.message}`); }
    deriv.entryPrice = realEntry; deriv.derivEntrySpot = realEntry; deriv.lastTradePrice = realEntry; deriv.currentContractId = bought.contractId; deriv.tradeMode = 'MULT_WS'; deriv.currentStake = bought.stake || deriv.currentStake; deriv.tradePeakPrice = realEntry; deriv.tradeLowPrice = realEntry;
    deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: getSymbol(), type: contractType, stake: deriv.currentStake, entryPrice: realEntry, exitPrice: realEntry, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
    deriv._dbTradeId = dbTradeId;
    log(`Bought ${contractType} Contract ${deriv.currentContractId} (int) via OTP WS Proposal->Buy Proposal=${bought.proposalId} MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} Stake $${deriv.currentStake} | Tick Entry ${tickPrice} | REAL Deriv Entry ${realEntry} | Monitoring: Bot Stop -$0.08 ONLY (NO Deriv server SL), STEP LOCK $0.03 / Buffer $0.02 | REAL PnL`);
    await deps.saveDerivToDb();
  } catch (e) {
    log(`Trade fail MULT ONLY x${DERIV_DEFAULTS.MULTIPLIER} - NO FALLBACK: ${e.message} | Will wait for next signal.`);
    deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeMode = null; deriv.lockArmed = false; deriv.stepLockLevel = null; deriv.serverClosedInfo = null; deriv.closeRetryCount = 0; deriv.cooldownUntil = Date.now() + 30 * 1000; deriv.tradePeakPrice = null; deriv.tradeLowPrice = null; deriv.tradeTickCount = 0; deriv.tradePeakPnl = 0; deriv.tradeFallFromPeak = 0; deriv.tradeStepHistory = []; deriv.tradeLowestPnl = 0; deriv.derivRealPnl = null; deriv.derivRealPnlAt = null; deriv.derivEntrySpot = null;
    await deps.saveDerivToDb();
  }
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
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
  if (deriv.priceHistory.length < 4) { deriv.lastSignal = `Building history: ${deriv.priceHistory.length}/4 ticks - waiting`; return; }
  const h = deriv.priceHistory.slice(-4); const m1 = h[1] - h[0]; const m2 = h[2] - h[1]; const m3 = h[3] - h[2];
  const upCount = [m1, m2, m3].filter((m) => m > 0).length; const downCount = [m1, m2, m3].filter((m) => m < 0).length; const flatCount = [m1, m2, m3].filter((m) => m === 0).length;
  const allUp = upCount === 3 || (upCount === 2 && flatCount === 1); const allDown = downCount === 3 || (downCount === 2 && flatCount === 1);
  if (!allUp && !allDown) { deriv.lastSignal = `Mixed ticks ${h.map((p) => p.toFixed(2)).join(' -> ')} - WAIT`; return; }
  const totalMove = Math.abs(h[3] - h[0]);
  const totalMovePct = h[0] > 0 ? (totalMove / h[0]) * 100 : 0;
  const minMovePct = DERIV_DEFAULTS.MIN_MOVE_PCT;
  if (totalMovePct < minMovePct) { deriv.lastSignal = `Streak ${allUp ? 'UP' : 'DOWN'} x3 but move ${totalMove.toFixed(4)} (${totalMovePct.toFixed(3)}%) < ${minMovePct}% - WAIT (flat)`; return; }
  if (allUp) { deriv.lastSignal = `TREND FOLLOW UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(4)} (${totalMovePct.toFixed(3)}%) >= ${minMovePct}% -> BUY UP (MULTUP x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY Stake $1.00)`; await derivPlaceTrade('MULTUP', price); }
  else if (allDown) { deriv.lastSignal = `TREND FOLLOW DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(4)} (${totalMovePct.toFixed(3)}%) >= ${minMovePct}% -> BUY DOWN (MULTDOWN x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY Stake $1.00)`; await derivPlaceTrade('MULTDOWN', price); }
}