// ==========================================
// deriv.js - V37-MISS25-DAILYSTOP-IMMEDIATE - EXPIRYMISS +-2.50 2m BOOKING + GRID32 SIM
// BOOKING: EXPIRYMISS 1HZ10V 2m barriers +-2.50 stake $0.35 sequential, one at a time
// Guardrails: payout >= $1.60 | miss PnL <= -$7.00 | 100 trades | DAILY +$3.00 / -$2.50 STOP
// BUTTONS: pause isRunning/enabled/isSolRunning + cooldown respected, sim continues, no booking
// GATE: rolling60m logged only, NOT blocking, NO n>=1200 warmup waiting
// START: fresh start wait 60s, then trade immediately
// SIM: GRID32 entry every tick, resolve 120 ticks, offsets +-0.50/1.00/1.50/2.50, quote scan 5min
// RECORDS: insertDerivTrade/updateDerivTradeResult + missStats seq/peak/streaks + POC logging
// UNTOUCHED: OTP WS, Fresh Start KEEPS records + grid n, CLEAR 1234 resets grid stats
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
  HL_OFFSETS: [0.50, 1.00, 1.50, 2.50],
  HL_DURATIONS: [120],
  RANGE_TYPES: ['EXPIRYRANGE', 'EXPIRYMISS'],
  HL_BOOK_INSIDE: 0.38,
  HL_MAX_OUTSIDE: 0.17,
  HL_BOOK_BREAKEVEN: 0.31,
  HL_TRAIN_WINS: 15,
  HL_TRAIN_TICKS: 30,
  SIM_ONLY: false,
  SIM_LOG_MS: 60000,
  QUOTE_SCAN_MS: 300000,
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: 2.50,
  DAILY_PROFIT: 3.00,
  SESSION_LOSS: 0.50,
  SESSION_PROFIT: 0.30,
  STOP_LOSS: Number(process.env.DERIV_STOP_LOSS || 0.38),
  LOCK_AT: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_ARM_ABOVE: Number(process.env.DERIV_LOCK_AT || 0.015),
  LOCK_STEP: Number(process.env.DERIV_LOCK_STEP || 0.01),
  LOCK_BUFFER: Number(process.env.DERIV_LOCK_BUFFER || 0.005),
  COOLDOWN_MINUTES: 15,
  MISS_OFFSET: 2.50,
  MISS_MIN_PAYOUT: 1.60,
  MISS_MAX_TRADES: 100,
  MISS_STOP_PNL: -7.00,
  MISS_COOLDOWN_MS: 3000,
  GATE_WINDOW_MS: 60 * 60 * 1000,
  GATE_MIN_WIN: 0.20,
  GATE_MIN_N: 1200,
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
  if (next.dailyProfit !== undefined) { const v = Number(next.dailyProfit); if (!Number.isFinite(v) || v <= 0 || v > 100) return { ok: false, error: 'Daily Profit must be 0.01 - 100' }; DERIV_DEFAULTS.DAILY_PROFIT = Number(v.toFixed(2)); }
  if (next.dailyLoss !== undefined) { const v = Number(next.dailyLoss); if (!Number.isFinite(v) || v <= 0 || v > 100) return { ok: false, error: 'Daily Loss must be 0.01 - 100' }; DERIV_DEFAULTS.DAILY_LOSS = Number(v.toFixed(2)); }
  log(`ADMIN RISK UPDATED: MISS25 stake fixed $0.35 daily +$${DERIV_DEFAULTS.DAILY_PROFIT.toFixed(2)} / -$${DERIV_DEFAULTS.DAILY_LOSS.toFixed(2)}`);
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
function quoteKey(type, dur, off) { return `${type}_${dur}t_${off.toFixed(2)}`; }
function emptyGridStats() {
  const g = { startedAt: new Date().toISOString(), cells: {}, quotes: {} };
  for (const dur of DERIV_DEFAULTS.HL_DURATIONS) {
    for (const off of DERIV_DEFAULTS.HL_OFFSETS) g.cells[gridKey(dur, off)] = { n: 0, w: 0 };
  }
  return g;
}
function emptyMissStats() { return { trades: 0, wins: 0, losses: 0, pnl: 0, stopped: null, startedAt: new Date().toISOString(), seq: '', peakPnl: 0, peakAtTrade: 0, curWinStreak: 0, curLossStreak: 0, maxWinStreak: 0, maxLossStreak: 0 }; }
const MISS_SEED_SEQ = 'WLLLL' + 'LWLLLW' + 'WLWLLW' + 'LLLLLL' + 'LWLLLW' + 'LLLWLL' + 'LLLLLL';
function normalizeMissStats() {
  if (!deriv.missStats || typeof deriv.missStats.trades !== 'number') deriv.missStats = emptyMissStats();
  const s = deriv.missStats;
  if (typeof s.seq !== 'string') s.seq = '';
  if (!s.seq && s.trades === 41 && s.wins === 9 && s.losses === 32) {
    s.seq = MISS_SEED_SEQ; s.peakPnl = 4.07; s.peakAtTrade = 17;
    s.curWinStreak = 0; s.curLossStreak = 8; s.maxWinStreak = 2; s.maxLossStreak = 8;
    log(`MISS25 RECORDS SEEDED: seq=${s.seq} peak=$${s.peakPnl} @#${s.peakAtTrade}`);
  }
  if (typeof s.peakPnl !== 'number') s.peakPnl = Math.max(0, s.pnl || 0);
  if (typeof s.peakAtTrade !== 'number') s.peakAtTrade = 0;
  if (typeof s.curWinStreak !== 'number') s.curWinStreak = 0;
  if (typeof s.curLossStreak !== 'number') s.curLossStreak = 0;
  if (typeof s.maxWinStreak !== 'number') s.maxWinStreak = s.curWinStreak;
  if (typeof s.maxLossStreak !== 'number') s.maxLossStreak = s.curLossStreak;
}

export let deriv = {
  isRunning: true, enabled: !!DERIV_TOKEN, connected: false, loginid: null, balance: 0, currency: 'USD',
  lastPrice: null, priceHistory: [], referencePrice: null, ema20: null, inTrade: false, currentContractId: null,
  currentType: null, currentStake: 0.35, tradesToday: 0, winsToday: 0, lossesToday: 0,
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
  hl: null, hlScanning: false, miss: null, missStats: emptyMissStats(),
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
let missBooking = false;
let missNextBookAt = 0;
let rollingOutcomes = [];
let lastGateLogAt = 0;
let lastBlockLogAt = 0;
function pruneRolling(now) {
  const cutoff = now - DERIV_DEFAULTS.GATE_WINDOW_MS;
  while (rollingOutcomes.length && rollingOutcomes[0].t < cutoff) rollingOutcomes.shift();
}
function gateState() {
  const now = Date.now();
  pruneRolling(now);
  const n = rollingOutcomes.length;
  const wins = rollingOutcomes.reduce((a, o) => a + (o.outside ? 1 : 0), 0);
  const win = n ? wins / n : 0;
  const open = n >= DERIV_DEFAULTS.GATE_MIN_N && win >= DERIV_DEFAULTS.GATE_MIN_WIN;
  return { open, n, wins, win };
}
function gateLine() {
  const g = gateState();
  return `GATE ${g.open ? 'OPEN' : 'CLOSED'} rolling60m win=${(g.win * 100).toFixed(1)}% (${g.wins}/${g.n}) need>=${(DERIV_DEFAULTS.GATE_MIN_WIN * 100).toFixed(1)}% n>=${DERIV_DEFAULTS.GATE_MIN_N} LOG-ONLY`;
}
function dailyStopReason() {
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) return `DAILY_PROFIT_$${deriv.dailyPnl.toFixed(2)}>=+$${DERIV_DEFAULTS.DAILY_PROFIT.toFixed(2)}`;
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) return `DAILY_LOSS_$${deriv.dailyPnl.toFixed(2)}<=-$${Math.abs(DERIV_DEFAULTS.DAILY_LOSS).toFixed(2)}`;
  return null;
}
function buttonBlockReason() {
  if (!deriv.enabled) return 'DISABLED';
  if (!deriv.isRunning) return 'PAUSED_BUTTON';
  if (deps && typeof deps.isSolRunning === 'function' && !deps.isSolRunning()) return 'SOL_PAUSED_BUTTON';
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return `COOLDOWN_${deriv.cooldownReason || ''}_until_${new Date(deriv.cooldownUntil).toISOString()}`;
  const d = dailyStopReason();
  if (d) { deriv.dailyStoppedReason = d; return d; }
  if (deriv.dailyStoppedReason) return `DAILY_STOPPED_${deriv.dailyStoppedReason}`;
  return null;
}
export function setDerivState(next) {
  if (next.risk) { delete next.risk; }
  deriv = { ...deriv, ...next };
  if (!Array.isArray(deriv.hlWinPatterns)) deriv.hlWinPatterns = [];
  deriv.hlWinPatterns = deriv.hlWinPatterns.filter((p) => p && Array.isArray(p.jumps) && p.jumps.length === 29).slice(0, DERIV_DEFAULTS.HL_TRAIN_WINS);
  deriv.hlTrain = { winsCollected: deriv.hlWinPatterns.length, target: DERIV_DEFAULTS.HL_TRAIN_WINS, trained: deriv.hlWinPatterns.length >= DERIV_DEFAULTS.HL_TRAIN_WINS, lastBestScore: null, lastMatchIndex: null };
  if (!deriv.gridStats || !deriv.gridStats.cells || !deriv.gridStats.cells[gridKey(120, 0.50)]) deriv.gridStats = emptyGridStats();
  if (!deriv.gridStats.quotes) deriv.gridStats.quotes = {};
  normalizeMissStats();
  deriv.miss = null; deriv.inTrade = false; deriv.currentContractId = null;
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
// ---- GRID32 SIM ----
function gridResolve(dur, entry, exitPrice) {
  const move = Math.abs(exitPrice - entry);
  for (const off of DERIV_DEFAULTS.HL_OFFSETS) {
    const cell = deriv.gridStats.cells[gridKey(dur, off)];
    cell.n += 1;
    if (move <= off) cell.w += 1;
  }
  rollingOutcomes.push({ t: Date.now(), outside: move > DERIV_DEFAULTS.MISS_OFFSET });
  pruneRolling(Date.now());
}
function gridLine(dur) {
  return DERIV_DEFAULTS.HL_OFFSETS.map((off) => {
    const c = deriv.gridStats.cells[gridKey(dur, off)];
    const wr = c.n ? c.w / c.n : 0;
    const qR = deriv.gridStats.quotes[quoteKey('EXPIRYRANGE', dur, off)];
    const qM = deriv.gridStats.quotes[quoteKey('EXPIRYMISS', dur, off)];
    const rangePart = qR ? ` RANGE BE=${(qR.breakeven * 100).toFixed(1)}% pay=$${qR.payout} edge=${c.n ? (wr * 100 - qR.breakeven * 100).toFixed(1) : '?'}pts` : ' RANGE BE=?';
    const missPart = qM ? ` MISS BE=${(qM.breakeven * 100).toFixed(1)}% pay=$${qM.payout} edge=${c.n ? ((1 - wr) * 100 - qM.breakeven * 100).toFixed(1) : '?'}pts` : ' MISS BE=?';
    return `+-${off.toFixed(2)}: ${c.w}/${c.n} ${(wr * 100).toFixed(1)}%${rangePart}${missPart}`;
  }).join(' | ');
}
function missLine() {
  const s = deriv.missStats;
  const wr = s.trades ? (s.wins / s.trades * 100).toFixed(1) : '0.0';
  return `MISS25 LIVE trades=${s.trades}/${DERIV_DEFAULTS.MISS_MAX_TRADES} W=${s.wins} L=${s.losses} win=${wr}% BE=20.8% sim=24.1% PnL=$${s.pnl.toFixed(2)} daily=$${deriv.dailyPnl.toFixed(2)} (+$${DERIV_DEFAULTS.DAILY_PROFIT.toFixed(2)}/-$${DERIV_DEFAULTS.DAILY_LOSS.toFixed(2)}) peak=$${(s.peakPnl || 0).toFixed(2)}@${s.peakAtTrade || 0} streak=${s.curWinStreak ? 'W' + s.curWinStreak : 'L' + (s.curLossStreak || 0)} maxW=${s.maxWinStreak || 0} maxL=${s.maxLossStreak || 0} seq=${s.seq || ''}${s.stopped ? ' STOPPED:' + s.stopped : ''}${deriv.dailyStoppedReason ? ' DAILY_STOPPED:' + deriv.dailyStoppedReason : ''}${!deriv.isRunning ? ' PAUSED' : ''}${deriv.inTrade ? ' IN_TRADE id=' + deriv.currentContractId : ''}`;
}
function simLog(force) {
  const now = Date.now();
  if (!force && now - lastSimLogAt < DERIV_DEFAULTS.SIM_LOG_MS) return;
  lastSimLogAt = now;
  log(`GRID32 2m: ${gridLine(120)}`);
  log(`${missLine()} | ${gateLine()}`);
  deriv.lastSignal = missLine();
  if (deps && deps.saveDerivToDb) deps.saveDerivToDb().catch(() => {});
}
function simOnTick(price) {
  const stillPending = [];
  for (const p of simPending) {
    p.age += 1;
    if (p.age === 120) gridResolve(120, p.entry, price);
    if (p.age < 120) stillPending.push(p);
  }
  simPending = stillPending;
  if (tickWindow.length >= DERIV_DEFAULTS.HL_TRAIN_TICKS) simPending.push({ entry: price, age: 0 });
  simLog(false);
  if (!quoteScanning && !deriv.inTrade && !missBooking && Date.now() - lastQuoteScanAt > DERIV_DEFAULTS.QUOTE_SCAN_MS) {
    lastQuoteScanAt = Date.now();
    quoteScanAll().catch((e) => log(`GRID32 QUOTE SCAN FAIL: ${e.message}`));
  }
}
async function rangeProposal(contractType, offset) {
  const res = await derivTradeWsSend({
    proposal: 1, amount: DERIV_DEFAULTS.STAKE, basis: 'stake',
    contract_type: contractType, currency: deriv.currency || 'USD',
    underlying_symbol: getSymbol(), duration: 2, duration_unit: 'm',
    barrier: `+${offset.toFixed(2)}`, barrier2: `-${offset.toFixed(2)}`,
  });
  if (res.error) throw new Error(`${contractType} 2m +-${offset.toFixed(2)}: ${res.error.code} - ${res.error.message}`);
  const p = res.proposal || {};
  if (!p.id) throw new Error(`${contractType} 2m +-${offset.toFixed(2)}: no proposal id`);
  const payout = Number(p.payout);
  const askPrice = Number(p.ask_price ?? DERIV_DEFAULTS.STAKE);
  return { id: p.id, payout, askPrice, breakeven: payout > 0 ? askPrice / payout : 1, spot: Number(p.spot) };
}
async function quoteScanAll() {
  if (quoteScanning) return;
  quoteScanning = true;
  try {
    await hlDiscover();
    await connectDerivTradeWs();
    for (const type of DERIV_DEFAULTS.RANGE_TYPES) {
      for (const off of DERIV_DEFAULTS.HL_OFFSETS) {
        if (deriv.inTrade || missBooking) { log(`GRID32 QUOTE SCAN PAUSED: MISS25 trade active`); return; }
        try {
          const r = await rangeProposal(type, off);
          deriv.gridStats.quotes[quoteKey(type, 120, off)] = {
            payout: r.payout, askPrice: r.askPrice,
            breakeven: Number(r.breakeven.toFixed(4)), at: new Date().toISOString(),
          };
          const c = deriv.gridStats.cells[gridKey(120, off)];
          const wr = c.n ? c.w / c.n : null;
          const winProb = wr === null ? null : (type === 'EXPIRYRANGE' ? wr : 1 - wr);
          const edge = winProb === null ? '?' : (winProb * 100 - r.breakeven * 100).toFixed(1);
          log(`GRID32 QUOTE ${type} 2m +-${off.toFixed(2)}: pay=$${r.payout} ask=$${r.askPrice} BE=${(r.breakeven * 100).toFixed(1)}% simWin=${winProb === null ? '?' : (winProb * 100).toFixed(1) + '%'} edge=${edge}pts n=${c.n}`);
        } catch (e) {
          log(`GRID32 QUOTE ${type} 2m +-${off.toFixed(2)} FAIL: ${e.message}`);
        }
        await sleep(300);
      }
    }
    simLog(true);
  } finally {
    quoteScanning = false;
  }
}
// ---- MISS25 BOOKING ----
async function maybeBookMiss(price) {
  if (missBooking || deriv.inTrade || quoteScanning) return;
  if (Date.now() < missNextBookAt) return;
  const block = buttonBlockReason();
  if (block) {
    if (Date.now() - lastBlockLogAt >= 60000) { lastBlockLogAt = Date.now(); log(`MISS25 BLOCKED ${block} | NO BOOKING, sim only | ${missLine()}`); }
    missNextBookAt = Date.now() + 5000;
    return;
  }
  const s = deriv.missStats;
  if (s.stopped) return;
  if (s.trades >= DERIV_DEFAULTS.MISS_MAX_TRADES) { s.stopped = `MAX_TRADES_${DERIV_DEFAULTS.MISS_MAX_TRADES}`; log(`MISS25 STOP: ${s.stopped} | ${missLine()}`); simLog(true); return; }
  if (s.pnl <= DERIV_DEFAULTS.MISS_STOP_PNL) { s.stopped = `STOP_PNL_$${DERIV_DEFAULTS.MISS_STOP_PNL}`; log(`MISS25 STOP: ${s.stopped} | ${missLine()}`); simLog(true); return; }
  const gate = gateState();
  missBooking = true;
  try {
    await hlDiscover();
    await connectDerivTradeWs();
    const block2 = buttonBlockReason();
    if (block2) { log(`MISS25 BLOCKED ${block2} | NO BOOKING | ${missLine()}`); missNextBookAt = Date.now() + 5000; return; }
    const prop = await rangeProposal('EXPIRYMISS', DERIV_DEFAULTS.MISS_OFFSET);
    if (!(prop.payout >= DERIV_DEFAULTS.MISS_MIN_PAYOUT)) {
      log(`MISS25 SKIP: payout $${prop.payout} < min $${DERIV_DEFAULTS.MISS_MIN_PAYOUT} spot=${prop.spot}`);
      missNextBookAt = Date.now() + 60000;
      return;
    }
    const buyRes = await derivTradeWsSend({ buy: prop.id, price: prop.askPrice });
    if (buyRes.error) throw new Error(`BUY ${buyRes.error.code} - ${buyRes.error.message}`);
    const buy = buyRes.buy || {};
    const contractId = Number(buy.contract_id);
    if (!contractId) throw new Error(`BUY no contract_id: ${JSON.stringify(buyRes).slice(0, 200)}`);
    deriv.inTrade = true;
    deriv.currentContractId = contractId;
    deriv.currentType = 'EXPIRYMISS';
    deriv.currentStake = DERIV_DEFAULTS.STAKE;
    deriv.entryPrice = Number(buy.spot ?? prop.spot ?? price);
    deriv.derivEntrySpot = deriv.entryPrice;
    deriv.tradeStartedAt = Date.now();
    deriv.tradeMode = 'MISS25';
    deriv.miss = { contractId, payout: Number(buy.payout ?? prop.payout), buyPrice: Number(buy.buy_price ?? prop.askPrice), entrySpot: deriv.entryPrice, exitSpot: null, profit: null, sold: false, pocPeakBid: null, pocPeakProfit: null, pocMaxMove: 0, pocValidToSell: null, lastPocLogAt: 0 };
    deriv.miss.gateWin = gate.win; deriv.miss.gateN = gate.n; deriv.miss.balanceBefore = deriv.balance; deriv.miss.dbTradeId = null;
    deriv.tradeReason = 'MISS25'; deriv.lastEntryKind = 'MISS25_IMMEDIATE';
    deriv.tradeRisk = { stake: DERIV_DEFAULTS.STAKE, offset: DERIV_DEFAULTS.MISS_OFFSET, payout: deriv.miss.payout, gateWin: gate.win, gateN: gate.n };
    deriv.tradesToday += 1;
    try {
      deriv._dbTradeId = await deps.insertDerivTrade({
        tradeNumber: deriv.tradesToday, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr,
        symbol: getSymbol(), type: 'EXPIRYMISS_2.50', stake: DERIV_DEFAULTS.STAKE,
        entryPrice: deriv.entryPrice, exitPrice: deriv.entryPrice, pnl: 0, outcome: 'PLACED',
        contractId: String(contractId), closedAt: new Date().toISOString(),
      });
      deriv.miss.dbTradeId = deriv._dbTradeId;
    } catch (e) { log(`MISS25 RECORD INSERT FAIL (trade continues): ${e.message}`); deriv._dbTradeId = null; }
    log(`MISS25 BOOKED #${s.trades + 1} id=${contractId} EXPIRYMISS 2m +-${DERIV_DEFAULTS.MISS_OFFSET.toFixed(2)} stake=$${deriv.miss.buyPrice} pay=$${deriv.miss.payout} spot=${deriv.entryPrice} barriers=${(deriv.entryPrice + 2.50).toFixed(3)}/${(deriv.entryPrice - 2.50).toFixed(3)} daily=$${deriv.dailyPnl.toFixed(2)} | ${gateLine()}`);
    derivTradeWsSend({ proposal_open_contract: 1, contract_id: contractId, subscribe: 1 }).catch((e) => log(`MISS25 POC subscribe fail: ${e.message}`));
    if (deps && deps.saveDerivToDb) deps.saveDerivToDb().catch(() => {});
  } catch (e) {
    log(`MISS25 BOOK FAIL: ${e.message} | retry in 15s`);
    missNextBookAt = Date.now() + 15000;
    if (/Trade WS closed/i.test(e.message)) closeTradeWs('miss book fail');
  } finally {
    missBooking = false;
  }
}
async function settleMiss(poc) {
  if (!deriv.inTrade || !deriv.miss || derivClosing) return;
  if (Number(poc.contract_id) !== Number(deriv.miss.contractId)) return;
  const isSold = poc.is_sold === 1 || poc.is_sold === true || poc.status === 'sold';
  const entrySpot = Number(poc.entry_spot ?? poc.entry_tick);
  if (Number.isFinite(entrySpot) && entrySpot > 0) { deriv.miss.entrySpot = entrySpot; deriv.entryPrice = entrySpot; }
  const exitSpot = Number(poc.exit_spot ?? poc.exit_tick);
  if (Number.isFinite(exitSpot) && exitSpot > 0) { deriv.miss.exitSpot = exitSpot; deriv.derivExitSpot = exitSpot; }
  const profit = Number(poc.profit);
  if (Number.isFinite(profit)) { deriv.miss.profit = Number(profit.toFixed(4)); deriv.livePnl = deriv.miss.profit; }
  const bidPrice = Number(poc.bid_price ?? poc.current_price ?? poc.sell_price);
  const currentSpot = Number(poc.current_spot ?? poc.spot ?? deriv.lastPrice);
  const validToSell = poc.is_valid_to_sell;
  if (validToSell !== undefined) deriv.miss.pocValidToSell = validToSell;
  if (Number.isFinite(bidPrice)) deriv.miss.pocPeakBid = deriv.miss.pocPeakBid === null ? bidPrice : Math.max(deriv.miss.pocPeakBid, bidPrice);
  if (Number.isFinite(profit)) deriv.miss.pocPeakProfit = deriv.miss.pocPeakProfit === null ? profit : Math.max(deriv.miss.pocPeakProfit, profit);
  const liveMove = (Number.isFinite(currentSpot) && deriv.miss.entrySpot) ? Math.abs(currentSpot - deriv.miss.entrySpot) : null;
  if (liveMove !== null) deriv.miss.pocMaxMove = Math.max(deriv.miss.pocMaxMove || 0, liveMove);
  if (!isSold && Date.now() - (deriv.miss.lastPocLogAt || 0) >= 10000) {
    deriv.miss.lastPocLogAt = Date.now();
    const age = deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : '?';
    log(`MISS25 POC id=${deriv.miss.contractId} age=${age}s status=${poc.status || '?'} is_valid_to_sell=${validToSell ?? '?'} bid=$${Number.isFinite(bidPrice) ? bidPrice.toFixed(2) : '?'} profit=$${Number.isFinite(profit) ? profit.toFixed(2) : '?'} spot=${Number.isFinite(currentSpot) ? currentSpot : '?'} entry=${deriv.miss.entrySpot} move=${liveMove === null ? '?' : liveMove.toFixed(3)} peakBid=$${deriv.miss.pocPeakBid === null ? '?' : deriv.miss.pocPeakBid.toFixed(2)} maxMove=${(deriv.miss.pocMaxMove || 0).toFixed(3)}`);
  }
  if (!isSold) return;
  derivClosing = true;
  try {
    const pnl = Number.isFinite(profit) ? Number(profit.toFixed(4)) : (Number(poc.sell_price || 0) - deriv.miss.buyPrice);
    const win = pnl > 0;
    const s = deriv.missStats;
    normalizeMissStats();
    s.trades += 1; s.pnl = Number((s.pnl + pnl).toFixed(4));
    if (win) s.wins += 1; else s.losses += 1;
    s.seq = (s.seq || '') + (win ? 'W' : 'L');
    if (win) { s.curWinStreak += 1; s.curLossStreak = 0; } else { s.curLossStreak += 1; s.curWinStreak = 0; }
    s.maxWinStreak = Math.max(s.maxWinStreak || 0, s.curWinStreak);
    s.maxLossStreak = Math.max(s.maxLossStreak || 0, s.curLossStreak);
    if (s.pnl > (s.peakPnl || 0)) { s.peakPnl = s.pnl; s.peakAtTrade = s.trades; }
    deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
    deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4));
    deriv.sessionTrades += 1;
    if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; }
    else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
    const move = (deriv.miss.exitSpot && deriv.miss.entrySpot) ? Math.abs(deriv.miss.exitSpot - deriv.miss.entrySpot).toFixed(3) : '?';
    const exitReason = win ? 'MISS_OUTSIDE' : 'MISS_INSIDE';
    const balanceBefore = deriv.miss.balanceBefore ?? deriv.balance;
    let balanceAfter = null;
    try { balanceAfter = await derivFetchBalance(); } catch {}
    const movement = { peakPnl: s.peakPnl, peakAtTrade: s.peakAtTrade, fallFromPeak: Number(((s.peakPnl || 0) - s.pnl).toFixed(4)), lowestPnl: Math.min(0, pnl), steps: [], ticks: 120, timeSec: deriv.tradeStartedAt ? Math.round((Date.now() - deriv.tradeStartedAt) / 1000) : 120, high: null, low: null,
      miss: { offset: DERIV_DEFAULTS.MISS_OFFSET, payout: deriv.miss.payout, buyPrice: deriv.miss.buyPrice, entrySpot: deriv.miss.entrySpot, exitSpot: deriv.miss.exitSpot, move: move === '?' ? null : Number(move), gateWin: deriv.miss.gateWin ?? null, gateN: deriv.miss.gateN ?? null, seq: s.seq, tradeNumber: s.trades, pocPeakBid: deriv.miss.pocPeakBid, pocPeakProfit: deriv.miss.pocPeakProfit, pocMaxMove: deriv.miss.pocMaxMove, pocValidToSell: deriv.miss.pocValidToSell } };
    deriv.lastResult = { type: 'EXPIRYMISS_2.50', pnl, outcome: win ? 'WIN' : 'LOSS', entry: deriv.miss.entrySpot, exit: deriv.miss.exitSpot, contractId: String(deriv.miss.contractId), balanceBefore, balanceAfter, exitReason, movement, entryKind: deriv.lastEntryKind || 'MISS25_IMMEDIATE', at: new Date().toISOString() };
    try { await deps.updateDerivTradeResult(deriv.miss.dbTradeId ?? deriv._dbTradeId, pnl, win ? 'WIN' : 'LOSS', deriv.miss.exitSpot, exitReason, movement); }
    catch (e) { log(`MISS25 RECORD UPDATE FAIL: ${e.message}`); }
    log(`MISS25 ${win ? 'WIN' : 'LOSS'} #${s.trades} id=${deriv.miss.contractId} PnL=$${pnl.toFixed(2)} entry=${deriv.miss.entrySpot} exit=${deriv.miss.exitSpot} move=${move} peakBid=$${deriv.miss.pocPeakBid === null ? '?' : deriv.miss.pocPeakBid.toFixed(2)} peakProfit=$${deriv.miss.pocPeakProfit === null ? '?' : deriv.miss.pocPeakProfit.toFixed(2)} maxMove=${(deriv.miss.pocMaxMove || 0).toFixed(3)} validToSell=${deriv.miss.pocValidToSell ?? '?'} | ${missLine()}`);
    if (s.trades >= DERIV_DEFAULTS.MISS_MAX_TRADES) { s.stopped = `MAX_TRADES_${DERIV_DEFAULTS.MISS_MAX_TRADES}`; log(`MISS25 STOP: ${s.stopped} | FINAL ${missLine()}`); }
    if (s.pnl <= DERIV_DEFAULTS.MISS_STOP_PNL) { s.stopped = `STOP_PNL_$${DERIV_DEFAULTS.MISS_STOP_PNL}`; log(`MISS25 STOP: ${s.stopped} | FINAL ${missLine()}`); }
    const dStop = dailyStopReason();
    if (dStop) { deriv.dailyStoppedReason = dStop; log(`MISS25 DAILY STOP: ${dStop} | NO MORE BOOKING TODAY | ${missLine()}`); }
    resetTradeState();
    missNextBookAt = Date.now() + DERIV_DEFAULTS.MISS_COOLDOWN_MS;
    if (deps && deps.saveDerivToDb) await deps.saveDerivToDb().catch(() => {});
  } finally { derivClosing = false; }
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
    if (old) log(`New session ${info.sessionLabel} Lagos. MISS25 BOOKING + GRID32 SIM | ${missLine()}`);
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
  deriv.tradeRisk = null; deriv.hl = null; deriv.hlScanning = false; deriv.miss = null; derivClosing = false;
}
export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | W: ${y.wins} | L: ${y.losses} | PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  tickWindow = []; simPending = []; rollingOutcomes = []; lastGateLogAt = 0;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). MISS25 BOOKING + GRID32 SIM daily +$${DERIV_DEFAULTS.DAILY_PROFIT.toFixed(2)}/-$${DERIV_DEFAULTS.DAILY_LOSS.toFixed(2)} | grid n=${deriv.gridStats.cells[gridKey(120, 0.50)].n} KEPT | ${missLine()}`);
  await deps.saveDerivToDb();
}
export async function clearDerivDailyLimit(code) {
  if (String(code) !== '1234') { log(`ADMIN CLEAR DAILY LIMIT FAILED: Wrong code`); return { ok: false, error: 'WRONG CODE' }; }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday; const prevSession = deriv.sessionPnl;
  deriv.dailyPnl = 0; deriv.sessionPnl = 0; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0;
  deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.dailyStoppedReason = null; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
  deriv.gridStats = emptyGridStats(); deriv.missStats = emptyMissStats(); simPending = []; rollingOutcomes = []; lastGateLogAt = 0; lastSimLogAt = 0; lastQuoteScanAt = Date.now(); missNextBookAt = Date.now() + 60000;
  if (!deriv.inTrade) resetTradeState();
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`ADMIN CLEAR DAILY LIMIT OK: Prev Daily $${prevDaily} Trades ${prevTrades} Session $${prevSession} -> RESET | Journal KEPT | GRID32 stats RESET n=0 | MISS25 stats RESET | first book in 60s`);
  try { await deps.saveDerivToDb(); } catch {}
  return { ok: true, prevDaily, prevTrades, prevSession, dailyPnl: 0, message: 'Daily limit cleared - grid + miss stats reset, first book in 60s' };
}
function freshStartOnDeploy() {
  if (bootFreshDone) return Promise.resolve();
  if (bootFreshPromise) return bootFreshPromise;
  bootFreshPromise = (async () => {
    log(`V37-MISS25-DAILYSTOP-IMMEDIATE FRESH START: Closing ALL open trades, KEEPING records + grid n + miss stats, wait 60s then BOOKING EXPIRYMISS +-2.50, daily +$${DERIV_DEFAULTS.DAILY_PROFIT.toFixed(2)}/-$${DERIV_DEFAULTS.DAILY_LOSS.toFixed(2)}`);
    try {
      const openIds = (await derivFetchOpenContractIds()) || [];
      log(`V37 FRESH START: Found ${openIds.length} open contract(s): ${openIds.join(', ') || 'none'}`);
      for (const id of openIds) {
        const balBefore = await derivFetchBalance();
        const sold = await derivWsSell(id);
        await sleep(4000);
        const balAfter = await derivFetchBalance();
        const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
        log(`V37 FRESH START: Closed orphan ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN'} (not counted)`);
      }
    } catch (e) { log(`V37 FRESH START: Close-all failed (non-fatal): ${e.message}`); }
    const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
    resetTradeState();
    tickWindow = []; simPending = []; rollingOutcomes = []; lastGateLogAt = 0; lastSimLogAt = 0; lastQuoteScanAt = Date.now(); missNextBookAt = Date.now() + 60000;
    deriv.consecutiveLosses = 0; deriv.cooldownUntil = null; deriv.cooldownReason = null; deriv.sessionStoppedReason = null;
    const dStop = dailyStopReason();
    deriv.dailyStoppedReason = dStop || null;
    deriv.priceHistory = []; deriv.ema20 = null; deriv.ema20Value = null; deriv.referencePrice = null;
    const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
    normalizeMissStats();
    log(`V37-MISS25-DAILYSTOP-IMMEDIATE FRESH START DONE: KEPT Daily PnL $${prevDaily} Trades ${prevTrades} | GRID n=${deriv.gridStats.cells[gridKey(120, 0.50)].n} | Session ${deriv.sessionEndsAt} | ${getSymbol()} | ${missLine()} | first book in 60s, no gate waiting${dStop ? ' | DAILY STOPPED ' + dStop : ''}`);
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
    log(`Public WS open - subscribing Volatility 10 (1s) 1HZ10V MISS25+GRID32`);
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
function applyDerivRealPoc(poc) {
  if (!poc || !deriv.inTrade) return;
  settleMiss(poc).catch((e) => log(`MISS25 settle fail: ${e.message}`));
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
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code) => {
      log(`Trade WS closed code:${code}`); derivTradeWs = null; derivTradeWsAuthorized = false;
      for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); }
      derivTradePending.clear();
      if (deriv.inTrade && deriv.currentContractId) missNextBookAt = Date.now() + 5000;
    });
    ws.on('error', (err) => { log(`Trade WS error: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  if (derivTradeWs && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  try { const { wsUrl } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID)); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID); }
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
        const range = arr.filter((c) => c.contract_type === 'EXPIRYRANGE');
        const miss = arr.filter((c) => c.contract_type === 'EXPIRYMISS');
        for (const c of [...range, ...miss]) {
          log(`DISCOVER ${sym} ${c.contract_type}: expiry=${c.expiry_type} minDur=${c.min_contract_duration} maxDur=${c.max_contract_duration} barrierCat=${c.barrier_category || '?'}`);
        }
        if (sym === getSymbol() && miss.length) {
          hlConfig = { symbol: sym, highType: 'HIGHER', lowType: 'LOWER', expiry: 'intraday' };
          log(`DISCOVER CONFIG: ${sym} EXPIRYMISS intraday minDur=2m`);
          return hlConfig;
        }
      } catch (e) {
        log(`DISCOVER ${sym} ERROR: ${e.message}`);
        if (/Trade WS closed/i.test(e.message)) { await sleep(3000); await connectDerivTradeWs(); }
      }
      await sleep(400);
    }
    throw new Error('EXPIRYMISS_NOT_OFFERED_ON_1HZ10V - see DISCOVER lines');
  })();
  try { return await hlDiscoverPromise; }
  finally { hlDiscoverPromise = null; }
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
export async function derivPlaceTrade(a, b, c) {
  log(`MISS25 AUTO: derivPlaceTrade manual blocked, booking is automatic sequential`);
  return false;
}
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  tickWindow.push(price); if (tickWindow.length > DERIV_DEFAULTS.HL_TRAIN_TICKS) tickWindow.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!bootFreshDone) { await freshStartOnDeploy(); tickWindow = [price]; return; }
  resetSessionIfNeeded();
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) { deriv.cooldownUntil = null; deriv.cooldownReason = null; if (deps && deps.saveDerivToDb) deps.saveDerivToDb().catch(() => {}); }
  simOnTick(price);
  if (deriv.inTrade) {
    if (deriv.tradeStartedAt && Date.now() - deriv.tradeStartedAt > 135000 && Date.now() >= missNextBookAt) {
      missNextBookAt = Date.now() + 15000;
      log(`MISS25 WATCHDOG: polling POC id=${deriv.currentContractId} age=${Math.round((Date.now() - deriv.tradeStartedAt) / 1000)}s`);
      derivFetchClosedInfo(deriv.currentContractId).catch((e) => log(`MISS25 watchdog fail: ${e.message}`));
    }
    return;
  }
  if (tickWindow.length >= DERIV_DEFAULTS.HL_TRAIN_TICKS) {
    maybeBookMiss(price).catch((e) => log(`MISS25 book loop fail: ${e.message}`));
  }
}