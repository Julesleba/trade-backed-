// ==========================================
// deriv.js - V30-HL-V10-GRID-SIM - Higher/Lower Overlapping Channel - 1HZ10V
// WATCH ONLY: NO TRADES BOOKED. Grid sim offsets +-0.10/0.20/0.30/0.50 x durations 5t/10t
// Quote scan every 5min: proposal only, payout/inside/outside/breakeven per offset+duration
// Compare SIM winRate vs QUOTE breakeven. Edge only if sim winRate > breakeven with margin
// UNTOUCHED: OTP WS, REAL PnL POC, Fresh Start KEEPS records, CLEAR 1234 resets grid stats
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
  POST_TRADE_WAIT_MS: 20000,
  HL_OFFSETS: [0.10, 0.20, 0.30, 0.50],
  HL_DURATIONS: [5, 10],
  HL_BOOK_INSIDE: 0.38,
  HL_MAX_OUTSIDE: 0.17,
  HL_BOOK_BREAKEVEN: 0.31,
  HL_TRAIN_WINS: 15,
  HL_TRAIN_TICKS: 30,
  SIM_ONLY: true,
  SIM_LOG_MS: 60000,
  QUOTE_SCAN_MS: 300000,
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: Number(process.env.DERIV_DAILY_LOSS || 2.00),
  DAILY_PROFIT: Number(process.env.DERIV_DAILY_PROFIT || 3.00),
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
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

function gridKey(dur, off) { return `${dur}t_${off.toFixed(2)}`; }
function emptyGridStats() {
  const g = { startedAt: new Date().toISOString(), cells: {}, quotes: {} };
  for (const dur of DERIV_DEFAULTS.HL_DURATIONS) {
    for (const off of DERIV_DEFAULTS.HL_OFFSETS) g.cells[gridKey(dur, off)] = { n: 0, w: 0 };
  }
  return g;
}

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
  hlWinPatterns: [], hlTrain: { winsCollected: 0, target: 15, trained: false, lastBestScore: null, lastMatchIndex: null },
  gridStats: emptyGridStats(),
};
let derivClosing = false;
let bootFreshDone = false;
let bootFreshPromise = null;
let hlConfig = null;
let hlDiscoverPromise = null;
let tickWindow = [];
let simPending = [];
let lastSimLogAt = 0;
let lastQuoteScanAt = 0;
let quoteScanning = false;
export function setDerivState(next) {
  if (next.risk) { delete next.risk; }
  deriv = { ...deriv, ...next };
  if (!Array.isArray(deriv.hlWinPatterns)) deriv.hlWinPatterns = [];
  deriv.hlWinPatterns = deriv.hlWinPatterns.filter((p) => p && Array.isArray(p.jumps) && p.jumps.length === 29).slice(0, DERIV_DEFAULTS.HL_TRAIN_WINS);
  deriv.hlTrain = { winsCollected: deriv.hlWinPatterns.length, target: DERIV_DEFAULTS.HL_TRAIN_WINS, trained: deriv.hlWinPatterns.length >= DERIV_DEFAULTS.HL_TRAIN_WINS, lastBestScore: null, lastMatchIndex: null };
  if (!deriv.gridStats || !deriv.gridStats.cells || !deriv.gridStats.cells[gridKey(5, 0.10)]) deriv.gridStats = emptyGridStats();
  if (!deriv.gridStats.quotes) deriv.gridStats.quotes = {};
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
// ---- V30 GRID SIM: fake entry every tick, resolve at 5t and 10t, all offsets, NO BOOKING ----
function gridResolve(dur, entry, exitPrice) {
  const move = Math.abs(exitPrice - entry);
  for (const off of DERIV_DEFAULTS.HL_OFFSETS) {
    const cell = deriv.gridStats.cells[gridKey(dur, off)];
    cell.n += 1;
    if (move <= off) cell.w += 1;
  }
}
function gridLine(dur) {
  return DERIV_DEFAULTS.HL_OFFSETS.map((off) => {
    const key = gridKey(dur, off);
    const c = deriv.gridStats.cells[key];
    const wr = c.n ? (c.w / c.n * 100).toFixed(1) : '0.0';
    const q = deriv.gridStats.quotes[key];
    const be = q ? ` BE=${(q.breakeven * 100).toFixed(1)}% in=+$${q.insideProfit} out=-$${q.outsideLoss}` : ' BE=?';
    const edge = q && c.n ? ` edge=${(c.w / c.n * 100 - q.breakeven * 100).toFixed(1)}pts` : '';
    return `+-${off.toFixed(2)}: ${c.w}/${c.n} ${wr}%${be}${edge}`;
  }).join(' | ');
}
function simLog(force) {
  const now = Date.now();
  if (!force && now - lastSimLogAt < DERIV_DEFAULTS.SIM_LOG_MS) return;
  lastSimLogAt = now;
  log(`GRID30 5t: ${gridLine(5)}`);
  log(`GRID30 10t: ${gridLine(10)}`);
  const c = deriv.gridStats.cells[gridKey(5, 0.10)];
  deriv.lastSignal = `GRID30 SIM ONLY n=${c.n} NO TRADES`;
  if (deps && deps.saveDerivToDb) deps.saveDerivToDb().catch(() => {});
}
function simOnTick(price) {
  const stillPending = [];
  for (const p of simPending) {
    p.age += 1;
    if (p.age === 5) gridResolve(5, p.entry, price);
    if (p.age === 10) gridResolve(10, p.entry, price);
    if (p.age < 10) stillPending.push(p);
  }
  simPending = stillPending;
  if (tickWindow.length >= DERIV_DEFAULTS.HL_TRAIN_TICKS) simPending.push({ entry: price, age: 0 });
  simLog(false);
  if (!quoteScanning && Date.now() - lastQuoteScanAt > DERIV_DEFAULTS.QUOTE_SCAN_MS) {
    lastQuoteScanAt = Date.now();
    quoteScanAll().catch((e) => log(`GRID30 QUOTE SCAN FAIL: ${e.message}`));
  }
}
async function quoteScanAll() {
  if (quoteScanning) return;
  quoteScanning = true;
  try {
    await hlDiscover();
    await connectDerivTradeWs();
    for (const durVal of DERIV_DEFAULTS.HL_DURATIONS) {
      const dur = { value: durVal, unit: 't' };
      for (const off of DERIV_DEFAULTS.HL_OFFSETS) {
        try {
          const r = await hlScanPair(off, dur);
          deriv.gridStats.quotes[gridKey(durVal, off)] = {
            payoutH: r.higher.payout, payoutL: r.lower.payout,
            insideProfit: r.insideProfit, outsideLoss: r.outsideLoss,
            breakeven: Number(r.breakeven.toFixed(4)), at: new Date().toISOString(),
          };
          log(`GRID30 QUOTE ${durVal}t +-${off.toFixed(2)}: payH=$${r.higher.payout} payL=$${r.lower.payout} in=+$${r.insideProfit} out=-$${r.outsideLoss} BE=${(r.breakeven * 100).toFixed(1)}%`);
        } catch (e) {
          log(`GRID30 QUOTE ${durVal}t +-${off.toFixed(2)} FAIL: ${e.message}`);
        }
        await sleep(300);
      }
    }
    simLog(true);
  } finally {
    quoteScanning = false;
  }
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
    if (old) log(`New session ${info.sessionLabel} Lagos. GRID30 SIM ONLY no trades`);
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
  tickWindow = []; simPending = [];
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). GRID30 SIM ONLY no trades | grid n=${deriv.gridStats.cells[gridKey(5, 0.10)].n} KEPT`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  deriv.gridStats = emptyGridStats(); simPending = []; lastSimLogAt = 0; lastQuoteScanAt = 0;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET | Journal KEPT | GRID30 stats RESET n=0 | NO TRADES`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - grid stats reset' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
    log(`V30-GRID-SIM FRESH START: Closing ALL open trades, KEEPING records, NO NEW TRADES WILL BOOK`);
    try {
      const openIds = (await derivFetchOpenContractIds()) || [];
      log(`V30 FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
      for (const id of openIds) {
        const balBefore = await derivFetchBalance();
        const sold = await derivWsSell(id);
        await sleep(4000);
        const balAfter = await derivFetchBalance();
        const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
        log(`V30 FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted)`);
      }
    } catch (e) { log(`V30 FRESH START: Close-all failed (non-fatal): ${e.message}`); }
    const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
    resetTradeState();
    tickWindow = []; simPending = []; lastSimLogAt = 0; lastQuoteScanAt = 0;
    deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
    deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
    const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
    log(`V30-GRID-SIM FRESH START DONE: KEPT Daily PnL $${prevDaily} Trades ${prevTrades} | GRID n=${deriv.gridStats.cells[gridKey(5, 0.10)].n} | Session ${deriv.sessionEndsAt} | ${getSymbol()} | NO BOOKING quote scan in ~30 ticks`);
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
    log(`Public WS open - subscribing Volatility 10 (1s) 1HZ10V GRID30`);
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
// ---- DISCOVERY + QUOTE SCAN, PROPOSAL ONLY ----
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
        const byExpiry = (a, b) => {
          const rank = { tick: 0, intraday: 1, daily: 2 };
          return (rank[a.expiry_type] ?? 9) - (rank[b.expiry_type] ?? 9);
        };
        const hi = arr.filter((c) => c.contract_type === 'HIGHER').sort(byExpiry)[0];
        const lo = arr.filter((c) => c.contract_type === 'LOWER').sort(byExpiry).find((c) => c.expiry_type === hi?.expiry_type);
        if (hi && lo && sym === getSymbol()) {
          hlConfig = { symbol: sym, highType: 'HIGHER', lowType: 'LOWER', expiry: hi.expiry_type, minDur: hi.min_contract_duration, maxDur: hi.max_contract_duration };
          log(`DISCOVER CONFIG: ${sym} HIGHER/LOWER expiry=${hlConfig.expiry} minDur=${hi.min_contract_duration} maxDur=${hi.max_contract_duration}`);
          return hlConfig;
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
async function derivSettleTrade({ pnl, exitReason, exitPrice, dbTradeId, balanceBefore, balanceAfter }) {
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  const contractId = deriv.currentContractId; const entryPrice = deriv.entryPrice;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  const movement = { peakPnl: 0, fallFromPeak: 0, lowestPnl: 0, steps: [], ticks: 0, timeSec: 0, high: null, low: null, hl: null };
  deriv.lastResult = { type: 'HL_OVERLAP', pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice, exitReason, movement);
  log(`${outcome} HL_OVERLAP ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter}`);
  resetTradeState();
  await deps.saveDerivToDb();
}
async function checkHLExit(currentPrice) {
  if (!deriv.inTrade || !deriv.hl || derivClosing) return;
  if (!(deriv.hl.higher.sold && deriv.hl.lower.sold)) return;
  derivClosing = true;
  const balanceBefore = deriv.balance;
  const pnl = Number(((deriv.hl.higher.profit || 0) + (deriv.hl.lower.profit || 0)).toFixed(4));
  const exitPrice = deriv.hl.higher.exitSpot || deriv.hl.lower.exitSpot || deriv.derivExitSpot || currentPrice || deriv.entryPrice;
  const balanceAfter = await derivFetchBalance();
  await derivSettleTrade({ pnl, exitReason: pnl > 0 ? 'HL_INSIDE_BOTH_WIN' : 'HL_OUTSIDE_ONE_WIN', exitPrice, dbTradeId: deriv._dbTradeId, balanceBefore, balanceAfter });
}
export async function derivPlaceTrade(a, b, c) {
  log(`GRID30 SIM ONLY: derivPlaceTrade blocked, no booking`);
  return false;
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  tickWindow.push(price); if (tickWindow.length > DERIV_DEFAULTS.HL_TRAIN_TICKS) tickWindow.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) { await freshStartOnDeploy(); tickWindow = [price]; return; }
  resetSessionIfNeeded();
  if (deriv.inTrade) { await checkHLExit(price); return; }
  simOnTick(price);
}