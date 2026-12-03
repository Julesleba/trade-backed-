import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import crypto from 'crypto';
import pg from 'pg';

dotenv.config();

const { Pool } = pg;

const app = express();
app.use(express.json());
app.use(
  cors({
    origin: process.env.ALLOWED_ORIGIN || '*',
    allowedHeaders: ['Content-Type', 'x-admin-secret', 'x-admin-key', 'Authorization'],
    methods: ['GET', 'POST', 'OPTIONS'],
  })
);

// ==========================================
// 1. STRATEGY DEFAULTS & CONSTANTS - V7 + DROP GUARD
// ==========================================
const DEFAULTS = {
  SYMBOL: 'SOLUSDT',
  TRADE_AMOUNT_USDT: 5.5,
  MIN_TRADE_USDT: 5.10,
  TAKE_PROFIT_PERCENT: 0.022, // +2.2% - Hard TP, unchanged
  STOP_LOSS_PERCENT: 0.01, // -1.0% - Hard SL
  TRAIL_START_PERCENT: 0.008, // +0.8% - V7 CHANGED from +1.0% - trail starts earlier
  TRAIL_PULLBACK_PERCENT: 0.004, // -0.4% - unchanged
  REQUIRE_BOUNCE_TICK: true,
  PRICE_WINDOW_SIZE: 20, // 10m ONLY - 20 x 30s = 10m
  PRICE_WINDOW_10M: 20, // 20 x 30s = 10m - FIXED MODE
  // V7 SMART 10m - stricter
  TREND_MIN_EDGE_PERCENT: 0.0005, // price must be at least +0.05% above 10m avg, not just $0.01 above
  TREND_MAX_EXTEND_PERCENT: 0.008, // price must NOT be more than +0.8% above 10m avg - no chasing top
  TREND_MOMENTUM_MIN: 0.0002, // recent 5 avg must be at least +0.02% above old 5 avg - avg must be rising
  // NEW RULE: DROP GUARD -1.5% in 10m
  DROP_GUARD_PERCENT: 0.015, // if price is more than -1.5% below price 10 min ago, DO NOT BUY even if Smart 10m says buy
  FEE_RATE_PER_SIDE: 0.001, // 0.10% per side
  MAX_CONSECUTIVE_LOSSES: 4,
  DAILY_LOSS_PERCENT_OF_AMOUNT: 0.08, // 8% of $5.50 = $0.44
  MAX_DAILY_LOSS_USDT: 0.44,
  COOLDOWN_MINUTES: 15, // after EVERY sell, win or loss
  POLL_INTERVAL_MS: 30 * 1000,
  TIMEZONE: 'Africa/Lagos',
};

// ==========================================
// 2. NEON DB & BINANCE SPOT CONFIG
// ==========================================
if (!process.env.DATABASE_URL) {
  console.error('Missing DATABASE_URL in environment variables.');
  process.exit(1);
}

const db = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});

const USE_BINANCE_TESTNET = (process.env.BINANCE_TESTNET ?? process.env.USE_TESTNET ?? 'true') !== 'false';
const BINANCE_BASE_URL = USE_BINANCE_TESTNET
  ? 'https://testnet.binance.vision/api'
  : 'https://api.binance.com/api';

const BINANCE_API_KEY = process.env.BINANCE_API_KEY || '';
const BINANCE_API_SECRET = process.env.BINANCE_API_SECRET || '';

let binanceTimeOffset = 0;

async function binancePublicRequest(path, params = {}) {
  const qs = new URLSearchParams(params).toString();
  const url = `${BINANCE_BASE_URL}${path}${qs ? `?${qs}` : ''}`;
  const res = await fetch(url);
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.code) {
    throw new Error(data.msg || `Binance public request failed (${res.status})`);
  }
  return data;
}

async function syncBinanceTime() {
  try {
    const data = await binancePublicRequest('/v3/time');
    binanceTimeOffset = data.serverTime - Date.now();
    console.log(`Binance time synced, offset: ${binanceTimeOffset}ms`);
  } catch (err) {
    console.error('Binance time sync failed, using local time:', err.message);
    binanceTimeOffset = 0;
  }
}

function signBinanceParams(params = {}) {
  if (!BINANCE_API_KEY || !BINANCE_API_SECRET) {
    throw new Error('Missing BINANCE_API_KEY or BINANCE_API_SECRET in environment variables.');
  }
  const query = new URLSearchParams({
    ...params,
    recvWindow: '5000',
    timestamp: (Date.now() + binanceTimeOffset).toString(),
  }).toString();
  const signature = crypto.createHmac('sha256', BINANCE_API_SECRET).update(query).digest('hex');
  return `${query}&signature=${signature}`;
}

async function binanceSignedRequest(method, path, params = {}) {
  const signedQs = signBinanceParams(params);
  const url = `${BINANCE_BASE_URL}${path}?${signedQs}`;
  const res = await fetch(url, {
    method,
    headers: { 'X-MBX-APIKEY': BINANCE_API_KEY },
  });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.code) {
    throw new Error(data.msg || `Binance signed request failed (${res.status})`);
  }
  return data;
}

// ==========================================
// 3. BOT STATE
// ==========================================
let state = {
  isRunning: true,
  tradeAmountUsdt: DEFAULTS.TRADE_AMOUNT_USDT,
  maxDailyLossUsdt: DEFAULTS.MAX_DAILY_LOSS_USDT,
  requireBounceTick: DEFAULTS.REQUIRE_BOUNCE_TICK,
  currentDate: '',
  referencePrice: null,
  buyTargetPrice: null,
  inPosition: false,
  entryPrice: null,
  highestPriceSinceEntry: null,
  trailingActive: false,
  takeProfitPrice: null,
  stopLossPrice: null,
  trailStartPrice: null,
  trailingStopPrice: null,
  purchasedQty: 0,
  tradesToday: 0,
  consecutiveLosses: 0,
  winsToday: 0,
  lossesToday: 0,
  dailyPnlUsdt: 0,
  cooldownUntil: null,
  lastPrice: null,
  priceHistory: [],
  logs: [],
  adaptiveMode: 'SMART_10M',
  lastTradeOutcome: null,
};

function calcDailyLossFromAmount(amountUsdt) {
  return Number((amountUsdt * DEFAULTS.DAILY_LOSS_PERCENT_OF_AMOUNT).toFixed(2));
}

// ==========================================
// 4. DATABASE INITIALIZATION & PERSISTENCE
// ==========================================
async function initDatabase() {
  await db.query(`
    CREATE TABLE IF NOT EXISTS bot_state (
      id INTEGER PRIMARY KEY,
      data JSONB NOT NULL,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS trade_journal (
      id SERIAL PRIMARY KEY,
      trade_number INTEGER,
      trade_date TEXT,
      entry_price DOUBLE PRECISION,
      exit_price DOUBLE PRECISION,
      qty DOUBLE PRECISION,
      pnl_usdt DOUBLE PRECISION,
      outcome TEXT,
      reason TEXT,
      closed_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS bot_logs (
      id SERIAL PRIMARY KEY,
      message TEXT,
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  const res = await db.query('SELECT data FROM bot_state WHERE id = 1');
  if (res.rows.length > 0 && res.rows[0].data) {
    state = {
      ...state,
      ...res.rows[0].data,
      tradeAmountUsdt: Number(res.rows[0].data.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT),
      maxDailyLossUsdt: calcDailyLossFromAmount(Number(res.rows[0].data.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT)),
      logs: Array.isArray(res.rows[0].data.logs) ? res.rows[0].data.logs.slice(0, 100) : [],
      priceHistory: Array.isArray(res.rows[0].data.priceHistory)
        ? res.rows[0].data.priceHistory.slice(-DEFAULTS.PRICE_WINDOW_SIZE)
        : [],
      adaptiveMode: 'SMART_10M',
      lastTradeOutcome: res.rows[0].data.lastTradeOutcome || null,
      trailStartPrice: res.rows[0].data.entryPrice ? Number((res.rows[0].data.entryPrice * (1 + DEFAULTS.TRAIL_START_PERCENT)).toFixed(4)) : (res.rows[0].data.trailStartPrice || null),
      trailingStopPrice: res.rows[0].data.trailingStopPrice || null,
    };
  } else {
    state.maxDailyLossUsdt = calcDailyLossFromAmount(state.tradeAmountUsdt);
    await saveStateToDb();
  }
}

async function saveStateToDb() {
  try {
    await db.query(
      `INSERT INTO bot_state (id, data, updated_at) VALUES (1, $1::jsonb, NOW())
       ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW();`,
      [JSON.stringify(state)]
    );
  } catch (err) {
    console.error('Failed saving state to Neon DB:', err.message);
  }
}

async function insertTradeToDb(record) {
  try {
    await db.query(
      `INSERT INTO trade_journal
        (trade_number, trade_date, entry_price, exit_price, qty, pnl_usdt, outcome, reason, closed_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9);`,
      [record.tradeNumber, record.date, record.entryPrice, record.exitPrice, record.qty, record.pnlUsdt, record.outcome, record.reason, record.closedAt]
    );
  } catch (err) {
    console.error('Failed inserting trade to Neon DB:', err.message);
  }
}

async function getRecentTradesFromDb(limit = 50) {
  const res = await db.query(
    `SELECT id, trade_number AS "tradeNumber", trade_date AS "date", entry_price AS "entryPrice",
      exit_price AS "exitPrice", qty, pnl_usdt AS "pnlUsdt", outcome, reason, closed_at AS "closedAt"
     FROM trade_journal ORDER BY id DESC LIMIT $1;`,
    [limit]
  );
  return res.rows;
}

async function getDailyReport(dateStr) {
  const res = await db.query(
    `SELECT COUNT(*)::int AS trades, COALESCE(SUM(pnl_usdt),0)::float AS total_pnl,
      COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins,
      COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses,
      COALESCE(SUM(CASE WHEN pnl_usdt>0 THEN pnl_usdt ELSE 0 END),0)::float AS gross_win,
      COALESCE(SUM(CASE WHEN pnl_usdt<0 THEN pnl_usdt ELSE 0 END),0)::float AS gross_loss
     FROM trade_journal WHERE trade_date = $1;`,
    [dateStr]
  );
  const r = res.rows[0];
  return {
    date: dateStr,
    trades: r.trades,
    wins: r.wins,
    losses: r.losses,
    winRate: r.trades ? Number(((r.wins / r.trades) * 100).toFixed(1)) : 0,
    totalPnlUsdt: Number(r.total_pnl.toFixed(4)),
    grossWin: Number(r.gross_win.toFixed(4)),
    grossLoss: Number(r.gross_loss.toFixed(4)),
    verdict: r.total_pnl > 0 ? 'WIN DAY' : r.total_pnl < 0 ? 'LOSS DAY' : 'NO TRADES / BREAKEVEN',
  };
}

async function getWeeklyReport() {
  const res = await db.query(
    `SELECT trade_date AS date, COUNT(*)::int AS trades,
      COALESCE(SUM(pnl_usdt),0)::float AS total_pnl,
      COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins,
      COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses
     FROM trade_journal
     WHERE trade_date >= TO_CHAR((NOW() AT TIME ZONE 'Africa/Lagos') - INTERVAL '6 days', 'YYYY-MM-DD')
     GROUP BY trade_date ORDER BY trade_date ASC;`
  );
  const days = res.rows.map((d) => ({
    date: d.date,
    trades: d.trades,
    wins: d.wins,
    losses: d.losses,
    totalPnlUsdt: Number(d.total_pnl.toFixed(4)),
  }));
  const totalPnl = days.reduce((a, d) => a + d.totalPnlUsdt, 0);
  const totalTrades = days.reduce((a, d) => a + d.trades, 0);
  const totalWins = days.reduce((a, d) => a + d.wins, 0);
  return {
    period: 'Last 7 Days',
    days,
    summary: {
      totalTrades,
      totalWins,
      totalLosses: totalTrades - totalWins,
      winRate: totalTrades ? Number(((totalWins / totalTrades) * 100).toFixed(1)) : 0,
      totalPnlUsdt: Number(totalPnl.toFixed(4)),
      verdict: totalPnl > 0 ? 'WIN WEEK' : totalPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK',
    },
  };
}

// ==========================================
// 5. HELPER FUNCTIONS
// ==========================================
function addLog(message) {
  const timestamp = new Date().toLocaleString('en-GB', { timeZone: DEFAULTS.TIMEZONE });
  const entry = `[${timestamp} WAT] ${message}`;
  console.log(entry);
  state.logs.unshift(entry);
  if (state.logs.length > 100) state.logs.pop();
  db.query('INSERT INTO bot_logs (message) VALUES ($1)', [entry]).catch(() => {});
}

function getLagosTimeInfo() {
  const now = new Date();
  const dateStr = now.toLocaleDateString('en-CA', { timeZone: DEFAULTS.TIMEZONE });
  const hourStr = now.toLocaleTimeString('en-GB', { timeZone: DEFAULTS.TIMEZONE, hour: '2-digit', hour12: false });
  return { dateStr, hour: parseInt(hourStr, 10) };
}

function getRollingAverage(prices) {
  if (!prices.length) return null;
  const sum = prices.reduce((acc, p) => acc + p, 0);
  return Number((sum / prices.length).toFixed(4));
}

function getAdaptiveLabel() {
  return '10m SMART + DROP GUARD';
}

// ==========================================
// NEW RULE: DROP GUARD -1.5% in 10m
// If price now is more than -1.5% below price 10 min ago, DO NOT BUY
// even if Smart 10m says buy. This stops buying a crash / falling knife.
// ==========================================
function getDropGuard(livePrice) {
  const history = state.priceHistory || [];
  // history already includes livePrice (pushed in runTradingCycle before check)
  // Need at least 10 polls (5 min) to have a meaningful 10m comparison, else allow buy
  if (history.length < 10) {
    return { blocked: false, dropPct: 0, price10mAgo: null, priceNow: livePrice, reason: 'Not enough 10m data yet' };
  }
  // Price 10 min ago = 20 polls ago. If we don't have 20 yet, use oldest we have.
  const idx10mAgo = history.length >= 20 ? history.length - 20 : 0;
  const price10mAgo = Number(history[idx10mAgo]);
  const priceNow = Number(livePrice);
  if (!price10mAgo || !priceNow) return { blocked: false, dropPct: 0, price10mAgo, priceNow };
  const dropPct = Number((((priceNow - price10mAgo) / price10mAgo) * 100).toFixed(3));
  const blocked = dropPct < -(DEFAULTS.DROP_GUARD_PERCENT * 100); // dropPct < -1.5
  return { blocked, dropPct, price10mAgo, priceNow, reason: blocked ? 'Price dropped more than -1.5% in 10m' : 'Drop Guard OK' };
}

function getTrailingInfo() {
  if (!state.inPosition || !state.entryPrice || !state.purchasedQty) {
    return {
      trailStartPrice: null,
      trailStartProfitGross: null,
      trailStartProfitNet: null,
      trailingStopPrice: null,
      trailingStopProfitGross: null,
      trailingStopProfitNet: null,
      trailingActive: false,
      distanceToTrailStartUsdt: null,
      distanceToTrailStartPercent: null,
      trailStartText: 'No position',
      trailStopText: 'No position',
    };
  }
  const entry = Number(state.entryPrice);
  const qty = Number(state.purchasedQty);
  const peak = Number(state.highestPriceSinceEntry || entry);
  const trailStart = Number((entry * (1 + DEFAULTS.TRAIL_START_PERCENT)).toFixed(4));
  const trailStop = state.trailingActive ? Number((peak * (1 - DEFAULTS.TRAIL_PULLBACK_PERCENT)).toFixed(4)) : null;
  const calcNet = (exitPrice) => {
    const gross = (exitPrice - entry) * qty;
    const fees = (entry * qty + exitPrice * qty) * DEFAULTS.FEE_RATE_PER_SIDE;
    return { gross: Number(gross.toFixed(4)), net: Number((gross - fees).toFixed(4)) };
  };
  const atStart = calcNet(trailStart);
  const atStop = trailStop ? calcNet(trailStop) : { gross: null, net: null };
  const now = Number(state.lastPrice || entry);
  return {
    trailStartPrice: trailStart,
    trailStartProfitGross: atStart.gross,
    trailStartProfitNet: atStart.net,
    trailingStopPrice: trailStop,
    trailingStopProfitGross: atStop.gross,
    trailingStopProfitNet: atStop.net,
    trailingActive: !!state.trailingActive,
    distanceToTrailStartUsdt: Number(((trailStart - now) * qty).toFixed(4)),
    distanceToTrailStartPercent: Number((((trailStart - now) / entry) * 100).toFixed(3)),
    trailStartText: state.trailingActive
      ? `TRAIL ACTIVE - Started at $${trailStart} (+0.8%)`
      : `Trail starts at $${trailStart} (+0.8%) - Need +$${Math.max(0, (trailStart - now)).toFixed(4)} more`,
    trailStopText: trailStop
      ? `If price falls to $${trailStop} (-0.4% from peak $${peak}) bot sells for +$${atStop.net} net`
      : `No trail stop yet - waiting for $${trailStart}`,
  };
}

async function resetDailyStats(newDateStr) {
  if (state.currentDate) {
    try {
      const y = await getDailyReport(state.currentDate);
      addLog(`DAILY REPORT ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnlUsdt} | ${y.verdict}`);
    } catch (e) { }
  }
  state.currentDate = newDateStr;
  state.referencePrice = null;
  state.buyTargetPrice = null;
  state.tradesToday = 0;
  state.consecutiveLosses = 0;
  state.winsToday = 0;
  state.lossesToday = 0;
  state.dailyPnlUsdt = 0;
  state.cooldownUntil = null;
  state.maxDailyLossUsdt = calcDailyLossFromAmount(state.tradeAmountUsdt);
  state.adaptiveMode = 'SMART_10M';
  state.lastTradeOutcome = null;
  addLog(`New trading day initialized (${newDateStr}). Daily counters reset. Total Amount: $${state.tradeAmountUsdt} | Auto Daily Loss Limit: $${state.maxDailyLossUsdt} | Trend: 10m SMART + DROP GUARD -1.5% | Cooldown: 15m | SL -1.0% | Trail +0.8% / -0.4%`);
  await saveStateToDb();
}

async function setReferencePrice(price) {
  state.referencePrice = price;
  state.buyTargetPrice = null;
  addLog(`Reference price set to $${price.toFixed(4)} | No Dip - Buy on Smart Trend + Drop Guard + Bounce`);
  await saveStateToDb();
}

async function updateTrailingReference(livePrice) {
  return;
}

// ==========================================
// V7: SMART 10m - 4 checks, all must pass
// ==========================================
async function isUptrend(livePrice) {
  try {
    const windowSize = DEFAULTS.PRICE_WINDOW_10M;
    const history = (state.priceHistory || []).slice(0, -1).slice(-windowSize);
    if (history.length < 10) return true;
    const avg = history.reduce((a, b) => a + b, 0) / history.length;
    const edge = (livePrice - avg) / avg;

    if (edge < DEFAULTS.TREND_MIN_EDGE_PERCENT) {
      addLog(`SMART 10m BLOCKED [1/4 Edge too small]: Price $${livePrice.toFixed(4)} is only ${(edge * 100).toFixed(3)}% above 10m avg $${avg.toFixed(4)} (need +0.05%) - flat, waiting`);
      return false;
    }
    if (edge > DEFAULTS.TREND_MAX_EXTEND_PERCENT) {
      addLog(`SMART 10m BLOCKED [2/4 Too extended]: Price $${livePrice.toFixed(4)} is ${(edge * 100).toFixed(3)}% above 10m avg $${avg.toFixed(4)} (max +0.8%) - too high, chasing top, waiting for pullback`);
      return false;
    }
    const old5 = history.slice(0, 5);
    const recent5 = history.slice(-5);
    const oldAvg = old5.reduce((a, b) => a + b, 0) / old5.length;
    const recentAvg = recent5.reduce((a, b) => a + b, 0) / recent5.length;
    const momentum = (recentAvg - oldAvg) / oldAvg;
    if (momentum < DEFAULTS.TREND_MOMENTUM_MIN) {
      addLog(`SMART 10m BLOCKED [3/4 Avg not rising]: Recent 5 avg $${recentAvg.toFixed(4)} vs Old 5 avg $${oldAvg.toFixed(4)} = ${(momentum * 100).toFixed(3)}% (need +0.02%) - trend flat / falling, waiting`);
      return false;
    }
    const last4 = [...history.slice(-3), livePrice];
    let upSteps = 0;
    for (let i = 1; i < last4.length; i++) if (last4[i] > last4[i - 1]) upSteps++;
    if (upSteps < 2) {
      addLog(`SMART 10m BLOCKED [4/4 Short-term falling]: Only ${upSteps}/3 last steps up - price dropping right now, waiting`);
      return false;
    }
    addLog(`SMART 10m PASSED: Price $${livePrice.toFixed(4)} is ${(edge * 100).toFixed(3)}% above avg $${avg.toFixed(4)} | Avg rising +${(momentum * 100).toFixed(3)}% | Last steps up ${upSteps}/3`);
    return true;
  } catch (err) {
    addLog(`Trend check failed (${err.message}) - allowing buy to keep old behaviour`);
    return true;
  }
}

// ==========================================
// 5b. LIVE PROFIT + REAL BALANCE HELPERS
// ==========================================
function calcLiveProfit() {
  const dailyClosed = Number(state.dailyPnlUsdt || 0);
  const trailing = getTrailingInfo();
  if (!state.inPosition || !state.entryPrice || !state.lastPrice || !state.purchasedQty) {
    return {
      status: 'WAITING',
      statusText: 'Waiting to Buy...',
      entryPrice: null,
      currentPrice: state.lastPrice,
      qty: 0,
      buyValue: 0,
      currentValue: 0,
      grossProfitUsdt: 0,
      grossPercent: 0,
      feesUsdt: 0,
      netProfitUsdt: 0,
      netPercent: 0,
      totalAmountPercent: 0,
      feeCovered: false,
      needToCoverFeesUsdt: 0,
      priceToCoverFees: null,
      dailyPnlClosed: dailyClosed,
      combinedWithDay: Number(dailyClosed.toFixed(4)),
      dayLossCovered: dailyClosed >= 0,
      needToCoverDayLossUsdt: dailyClosed < 0 ? Math.abs(dailyClosed) : 0,
      priceToCoverDayLoss: null,
      distanceToSlUsdt: null,
      distanceToSlPercent: null,
      panicLevel: 'WAITING',
      panicText: 'No position - waiting for next buy',
      trailing,
    };
  }
  const entry = Number(state.entryPrice);
  const now = Number(state.lastPrice);
  const qty = Number(state.purchasedQty);
  const buyValue = entry * qty;
  const currentValue = now * qty;
  const gross = Number(((now - entry) * qty).toFixed(4));
  const grossPercent = Number((((now - entry) / entry) * 100).toFixed(3));
  const fees = Number(((buyValue + currentValue) * DEFAULTS.FEE_RATE_PER_SIDE).toFixed(4));
  const net = Number((gross - fees).toFixed(4));
  const netPercent = Number(((net / buyValue) * 100).toFixed(3));
  const totalAmountPercent = Number((((currentValue - buyValue) / buyValue) * 100).toFixed(3));
  const feeCovered = gross >= fees;
  const needToCoverFees = feeCovered ? 0 : Number((fees - gross).toFixed(4));
  const priceToCoverFees = feeCovered ? null : Number((entry + (fees / qty)).toFixed(4));
  const combinedWithDay = Number((dailyClosed + net).toFixed(4));
  const dayLossCovered = dailyClosed >= 0 ? true : combinedWithDay >= 0;
  const needToCoverDayLoss = dayLossCovered ? 0 : Number(Math.abs(combinedWithDay).toFixed(4));
  const priceToCoverDayLoss = dayLossCovered ? null : Number((entry + ((fees - dailyClosed) / qty)).toFixed(4));
  const sl = Number(state.stopLossPrice || 0);
  const distanceToSlUsdt = sl ? Number(((now - sl) * qty).toFixed(4)) : null;
  const distanceToSlPercent = sl ? Number((((now - sl) / entry) * 100).toFixed(3)) : null;
  let panicLevel = 'GREEN';
  let panicText = 'HOLD - In profit, fees covered';
  if (net < 0 && distanceToSlPercent !== null && distanceToSlPercent < 0.35) {
    panicLevel = 'RED';
    panicText = 'THINK ABOUT PANIC - Close to SL (-1.0%), big loss';
  } else if (net < 0) {
    panicLevel = 'YELLOW';
    panicText = 'WATCH - In loss, but still far from SL (-1.0%)';
  } else if (!feeCovered) {
    panicLevel = 'YELLOW';
    panicText = 'WATCH - Small profit, fees not covered yet';
  }
  return {
    status: 'HOLDING',
    statusText: 'Holding...',
    entryPrice: entry,
    currentPrice: now,
    qty,
    buyValue: Number(buyValue.toFixed(4)),
    currentValue: Number(currentValue.toFixed(4)),
    grossProfitUsdt: gross,
    grossPercent,
    feesUsdt: fees,
    netProfitUsdt: net,
    netPercent,
    totalAmountPercent,
    feeCovered,
    needToCoverFeesUsdt: needToCoverFees,
    priceToCoverFees,
    dailyPnlClosed: dailyClosed,
    combinedWithDay,
    dayLossCovered,
    needToCoverDayLossUsdt: needToCoverDayLoss,
    priceToCoverDayLoss,
    distanceToSlUsdt,
    distanceToSlPercent,
    stopLossPrice: sl,
    takeProfitPrice: Number(state.takeProfitPrice || 0),
    panicLevel,
    panicText,
    trailing,
  };
}

async function getRealAccountBalance() {
  try {
    const data = await binanceSignedRequest('GET', '/v3/account');
    const balances = Array.isArray(data.balances) ? data.balances : [];
    const usdt = balances.find((b) => b.asset === 'USDT');
    const sol = balances.find((b) => b.asset === 'SOL');
    const usdtFree = usdt ? parseFloat(usdt.free) : 0;
    const usdtLocked = usdt ? parseFloat(usdt.locked) : 0;
    const solFree = sol ? parseFloat(sol.free) : 0;
    const solLocked = sol ? parseFloat(sol.locked) : 0;
    const solTotal = solFree + solLocked;
    const lastPrice = Number(state.lastPrice || 0);
    const solValueUsdt = Number((solTotal * lastPrice).toFixed(4));
    const totalValueUsdt = Number((usdtFree + usdtLocked + solValueUsdt).toFixed(4));
    return {
      available: true,
      network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
      usdtFree: Number(usdtFree.toFixed(4)),
      usdtLocked: Number(usdtLocked.toFixed(4)),
      usdtTotal: Number((usdtFree + usdtLocked).toFixed(4)),
      solFree: Number(solFree.toFixed(4)),
      solLocked: Number(solLocked.toFixed(4)),
      solTotal: Number(solTotal.toFixed(4)),
      solPrice: lastPrice,
      solValueUsdt,
      totalValueUsdt,
      note: USE_BINANCE_TESTNET ? 'Testnet fake balance' : 'Real Live balance - read only',
    };
  } catch (err) {
    return {
      available: false,
      network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
      usdtFree: 0, usdtLocked: 0, usdtTotal: 0,
      solFree: 0, solLocked: 0, solTotal: 0,
      solPrice: Number(state.lastPrice || 0),
      solValueUsdt: 0,
      totalValueUsdt: 0,
      note: 'Balance unavailable: ' + err.message,
    };
  }
}

// ==========================================
// 6. BINANCE EXCHANGE FUNCTIONS
// ==========================================
async function fetchLivePrice() {
  const data = await binancePublicRequest('/v3/ticker/price', { symbol: DEFAULTS.SYMBOL });
  const price = parseFloat(data.price);
  if (!Number.isFinite(price) || price <= 0) throw new Error('Ticker fetch failed: invalid price');
  return price;
}

async function getSolAvailableBalance() {
  const data = await binanceSignedRequest('GET', '/v3/account');
  const assetInfo = Array.isArray(data.balances) ? data.balances.find((b) => b.asset === 'SOL') : null;
  return assetInfo ? parseFloat(assetInfo.free) : 0;
}

async function getUsdtAvailableBalance() {
  const data = await binanceSignedRequest('GET', '/v3/account');
  const assetInfo = Array.isArray(data.balances) ? data.balances.find((b) => b.asset === 'USDT') : null;
  return assetInfo ? parseFloat(assetInfo.free) : 0;
}

async function executeMarketBuy(currentPrice) {
  const dashboardAmount = Number(state.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT);
  const freeUsdt = await getUsdtAvailableBalance();
  const amountUsdt = Number(Math.min(dashboardAmount, freeUsdt * 0.99).toFixed(2));
  if (amountUsdt < DEFAULTS.MIN_TRADE_USDT) {
    throw new Error(`Trade amount $${amountUsdt.toFixed(2)} < minimum $${DEFAULTS.MIN_TRADE_USDT}. Increase Total Amount in dashboard or top up USDT. Free: $${freeUsdt.toFixed(2)} | Dashboard: $${dashboardAmount.toFixed(2)}`);
  }

  addLog(`Bounce + DROP GUARD OK + SMART 10m UPTREND confirmed - No Dip! Buying $${amountUsdt.toFixed(2)} of ${DEFAULTS.SYMBOL} @ ~$${currentPrice.toFixed(4)} (Dashboard: $${dashboardAmount.toFixed(2)} | Free USDT: $${freeUsdt.toFixed(2)})...`);

  const solBalBefore = await getSolAvailableBalance();

  const order = await binanceSignedRequest('POST', '/v3/order', {
    symbol: DEFAULTS.SYMBOL,
    side: 'BUY',
    type: 'MARKET',
    quoteOrderQty: amountUsdt.toFixed(2),
  });

  await new Promise((r) => setTimeout(r, 2000));
  const solBalAfter = await getSolAvailableBalance();
  const sellableQty = Math.floor((solBalAfter - solBalBefore) * 1000) / 1000;
  if (sellableQty <= 0) throw new Error('Buy settled with 0 sellable SOL quantity (check minimum precision/balance).');

  let actualEntryPrice = currentPrice;
  const execQty = parseFloat(order.executedQty || '0');
  const cumQuote = parseFloat(order.cummulativeQuoteQty || '0');
  if (execQty > 0 && cumQuote > 0) actualEntryPrice = cumQuote / execQty;

  state.inPosition = true;
  state.entryPrice = Number(actualEntryPrice.toFixed(4));
  state.highestPriceSinceEntry = state.entryPrice;
  state.trailingActive = false;
  state.purchasedQty = sellableQty;
  state.takeProfitPrice = Number((state.entryPrice * (1 + DEFAULTS.TAKE_PROFIT_PERCENT)).toFixed(4));
  state.stopLossPrice = Number((state.entryPrice * (1 - DEFAULTS.STOP_LOSS_PERCENT)).toFixed(4));
  state.trailStartPrice = Number((state.entryPrice * (1 + DEFAULTS.TRAIL_START_PERCENT)).toFixed(4));
  state.trailingStopPrice = null;

  addLog(`BOUGHT ${sellableQty} SOL @ ACTUAL $${state.entryPrice.toFixed(4)} (ticker was $${currentPrice.toFixed(4)}) | Trail Start: $${state.trailStartPrice} (+0.8%) | Hard TP: $${state.takeProfitPrice} (+2.2%) | SL: $${state.stopLossPrice} (-1.0%) | Trend: 10m SMART + DROP GUARD OK | Cooldown after sell: 15m`);
  await saveStateToDb();
}

async function executeMarketSell(currentPrice, reason) {
  addLog(`Closing position (${reason}) at ~$${currentPrice.toFixed(4)}...`);
  const solBal = await getSolAvailableBalance();
  const qtyToSell = Math.floor(Math.min(state.purchasedQty || 0, solBal) * 1000) / 1000;
  if (qtyToSell <= 0) {
    addLog('Warning: No SOL balance found to sell. Resetting position state.');
    state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null;
    state.trailingActive = false; state.takeProfitPrice = null; state.stopLossPrice = null; state.trailStartPrice = null; state.trailingStopPrice = null; state.purchasedQty = 0;
    await saveStateToDb();
    return;
  }

  const order = await binanceSignedRequest('POST', '/v3/order', {
    symbol: DEFAULTS.SYMBOL, side: 'SELL', type: 'MARKET', quantity: qtyToSell.toString(),
  });

  let actualExitPrice = currentPrice;
  const execQty = parseFloat(order.executedQty || '0');
  const cumQuote = parseFloat(order.cummulativeQuoteQty || '0');
  if (execQty > 0 && cumQuote > 0) actualExitPrice = cumQuote / execQty;
  actualExitPrice = Number(actualExitPrice.toFixed(4));

  const entryRef = state.entryPrice || actualExitPrice;
  const grossPnl = (actualExitPrice - entryRef) * qtyToSell;
  const estimatedFees = (entryRef * qtyToSell + actualExitPrice * qtyToSell) * DEFAULTS.FEE_RATE_PER_SIDE;
  const netPnl = Number((grossPnl - estimatedFees).toFixed(4));
  const isWin = netPnl >= 0;

  state.tradesToday += 1;
  state.dailyPnlUsdt = Number((state.dailyPnlUsdt + netPnl).toFixed(4));
  if (isWin) { state.winsToday += 1; state.consecutiveLosses = 0; }
  else { state.lossesToday += 1; state.consecutiveLosses += 1; }

  const record = {
    tradeNumber: state.tradesToday, date: state.currentDate, entryPrice: entryRef,
    exitPrice: actualExitPrice, qty: qtyToSell, pnlUsdt: netPnl,
    outcome: isWin ? 'WIN' : 'LOSS', reason, closedAt: new Date().toISOString(),
  };
  await insertTradeToDb(record);
  addLog(`SOLD ${qtyToSell} SOL @ ACTUAL $${actualExitPrice.toFixed(4)} | ${record.outcome} ($${netPnl} net) | Daily PnL: $${state.dailyPnlUsdt}`);
  state.lastTradeOutcome = record.outcome;

  state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null;
  state.trailingActive = false; state.takeProfitPrice = null; state.stopLossPrice = null; state.trailStartPrice = null; state.trailingStopPrice = null; state.purchasedQty = 0;
  state.referencePrice = actualExitPrice;
  state.buyTargetPrice = null;
  state.cooldownUntil = Date.now() + DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
  addLog(`Cooldown WATCH active for 15m - FIXED. Reference kept at $${state.referencePrice} | Trend stays 10m SMART + DROP GUARD`);
  await saveStateToDb();
}

// ==========================================
// 7. MAIN TRADING ENGINE LOOP
// ==========================================
async function runTradingCycle() {
  if (!state.isRunning) return;
  try {
    const { dateStr } = getLagosTimeInfo();
    if (state.currentDate !== dateStr) await resetDailyStats(dateStr);

    const prevPrice = state.lastPrice;
    const livePrice = await fetchLivePrice();
    state.lastPrice = livePrice;
    state.priceHistory.push(livePrice);
    if (state.priceHistory.length > DEFAULTS.PRICE_WINDOW_SIZE) state.priceHistory.shift();

    if (state.inPosition && state.entryPrice) {
      if (state.highestPriceSinceEntry === null || livePrice > state.highestPriceSinceEntry) {
        state.highestPriceSinceEntry = livePrice;
      }
      const trailActivationPrice = state.entryPrice * (1 + DEFAULTS.TRAIL_START_PERCENT);
      state.trailStartPrice = Number(trailActivationPrice.toFixed(4));
      if (livePrice >= trailActivationPrice) state.trailingActive = true;
      const trailingStopPrice = state.trailingActive
        ? Number((state.highestPriceSinceEntry * (1 - DEFAULTS.TRAIL_PULLBACK_PERCENT)).toFixed(4))
        : null;
      state.trailingStopPrice = trailingStopPrice;
      if (trailingStopPrice !== null && livePrice <= trailingStopPrice) {
        await executeMarketSell(livePrice, `TRAILING_TP (peak $${state.highestPriceSinceEntry.toFixed(4)}, trail start $${state.trailStartPrice}, pull -0.4%)`);
      } else if (livePrice >= state.takeProfitPrice) {
        await executeMarketSell(livePrice, 'HARD_TAKE_PROFIT (+2.2%)');
      } else if (livePrice <= state.stopLossPrice) {
        await executeMarketSell(livePrice, 'STOP_LOSS (-1.0%)');
      } else {
        const t = getTrailingInfo();
        const trailInfo = state.trailingActive
          ? ` | TRAIL ACTIVE: Trail Stop $${trailingStopPrice} (sell for +$${t.trailingStopProfitNet} net if hit)`
          : ` | Trail Starts @ $${state.trailStartPrice} (+0.8%, +$${t.trailStartProfitNet} net if sold there) - Need +$${Math.max(0, state.trailStartPrice - livePrice).toFixed(4)} more`;
        addLog(`Holding SOL | Now: $${livePrice.toFixed(4)} | Peak: $${state.highestPriceSinceEntry.toFixed(4)}${trailInfo} | Hard TP $${state.takeProfitPrice} | Hard SL $${state.stopLossPrice}`);
      }
      await saveStateToDb();
      return;
    }

    if (state.consecutiveLosses >= DEFAULTS.MAX_CONSECUTIVE_LOSSES) return;
    if (state.dailyPnlUsdt <= -Math.abs(Number(state.maxDailyLossUsdt))) return;

    if (state.cooldownUntil && Date.now() < state.cooldownUntil) {
      if (!state.referencePrice) {
        state.referencePrice = livePrice;
      }
      const minsLeft = Math.max(0, Math.ceil((state.cooldownUntil - Date.now()) / 60000));
      addLog(`COOLDOWN WATCHING 15m FIXED | Price $${livePrice.toFixed(4)} | Reference $${state.referencePrice.toFixed(4)} | ${minsLeft}m left - watching, not buying | Trend: 10m SMART + DROP GUARD`);
      await saveStateToDb();
      return;
    }

    if (!state.referencePrice) {
      state.cooldownUntil = null;
      await setReferencePrice(livePrice);
      return;
    }

    await updateTrailingReference(livePrice);

    // --- NEW RULE: DROP GUARD - CHECK FIRST, BEFORE SMART 10m / BOUNCE ---
    // If price is more than -1.5% below price 10 min ago, DO NOT BUY even if Smart 10m says buy
    const dropGuard = getDropGuard(livePrice);
    if (dropGuard.blocked) {
      addLog(`⛔ DROP GUARD BLOCKED | Price dropped ${dropGuard.dropPct}% in 10m | 10m ago $${dropGuard.price10mAgo.toFixed(4)} -> Now $${dropGuard.priceNow.toFixed(4)} | More than -1.5% - DO NOT BUY even if Smart 10m says buy`);
      await saveStateToDb();
      return;
    }

    const bounceConfirmed = !state.requireBounceTick || prevPrice === null || livePrice > prevPrice;
    if (bounceConfirmed) {
      const uptrend = await isUptrend(livePrice);
      if (!uptrend) {
        await saveStateToDb();
        return;
      }
      await executeMarketBuy(livePrice);
    } else {
      await saveStateToDb();
    }
  } catch (error) {
    addLog(`ERROR in trading cycle: ${error.message}`);
    await saveStateToDb();
  }
}

// ==========================================
// 8. ROUTES
// ==========================================
function requireAdminAuth(req, res, next) {
  const secret = process.env.ADMIN_SECRET;
  if (!secret) return res.status(500).json({ error: 'ADMIN_SECRET is not configured on the server.' });
  const headerSecret = req.headers['x-admin-secret'] || req.headers['x-admin-key'];
  const authHeader = req.headers['authorization'];
  const bearerToken = authHeader && authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : null;
  const queryKey = req.query.key || req.query.adminKey;
  const provided = headerSecret || bearerToken || queryKey;
  if (!provided || provided !== secret) return res.status(401).json({ error: 'Unauthorized: invalid or missing admin secret.' });
  next();
}

app.get('/', (req, res) => {
  res.json({
    service: 'SOL/USDT Spot Bot Backend - V7 + DROP GUARD',
    network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
    status: state.isRunning ? 'RUNNING' : 'PAUSED',
    dateWAT: state.currentDate,
    lastPrice: state.lastPrice,
    inPosition: state.inPosition,
    referencePrice: state.referencePrice,
    buyTargetPrice: state.buyTargetPrice,
    takeProfitPrice: state.takeProfitPrice,
    stopLossPrice: state.stopLossPrice,
    trailStartPrice: state.trailStartPrice,
    trailingStopPrice: state.trailingStopPrice,
    highestPriceSinceEntry: state.highestPriceSinceEntry,
    trailingActive: state.trailingActive,
    trailingInfo: getTrailingInfo(),
    adaptiveMode: 'SMART_10M',
    adaptiveLabel: getAdaptiveLabel(),
    lastTradeOutcome: state.lastTradeOutcome,
    dropGuard: getDropGuard(state.lastPrice || 0),
    configSummary: 'V7: 10m SMART + DROP GUARD -1.5% | Cooldown 15m FIXED | TP +2.2% | SL -1.0% | Trail +0.8% / -0.4%',
    statsToday: {
      trades: state.tradesToday,
      wins: state.winsToday, losses: state.lossesToday,
      consecutiveLosses: state.consecutiveLosses, dailyPnlUsdt: state.dailyPnlUsdt,
    },
  });
});

app.get('/api/admin/dashboard', requireAdminAuth, async (req, res) => {
  try {
    const trades = await getRecentTradesFromDb(50);
    const dailyReport = state.currentDate ? await getDailyReport(state.currentDate) : null;
    const weeklyReport = await getWeeklyReport();
    const liveProfit = calcLiveProfit();
    const accountBalance = await getRealAccountBalance();
    const trailing = getTrailingInfo();
    const dropGuard = getDropGuard(state.lastPrice || 0);
    res.json({
      network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
      status: state.isRunning ? 'RUNNING' : 'PAUSED',
      config: {
        symbol: DEFAULTS.SYMBOL,
        tradeAmountUsdt: state.tradeAmountUsdt,
        maxDailyLossUsdt: state.maxDailyLossUsdt,
        requireBounceTick: state.requireBounceTick,
        takeProfitPercent: DEFAULTS.TAKE_PROFIT_PERCENT,
        stopLossPercent: DEFAULTS.STOP_LOSS_PERCENT,
        trailStartPercent: DEFAULTS.TRAIL_START_PERCENT,
        trailPullbackPercent: DEFAULTS.TRAIL_PULLBACK_PERCENT,
        cooldownMinutes: DEFAULTS.COOLDOWN_MINUTES,
        maxTradesPerDay: 'UNLIMITED - 24/7 (but 15m cooldown after every sell)',
        maxConsecutiveLosses: DEFAULTS.MAX_CONSECUTIVE_LOSSES,
        activeHoursWAT: '24/7 - No Restriction',
        adaptiveMode: 'SMART_10M',
        adaptiveLabel: getAdaptiveLabel(),
        lastTradeOutcome: state.lastTradeOutcome,
        trendWindow10m: DEFAULTS.PRICE_WINDOW_10M,
        trendMinEdgePercent: DEFAULTS.TREND_MIN_EDGE_PERCENT,
        trendMaxExtendPercent: DEFAULTS.TREND_MAX_EXTEND_PERCENT,
        trendMomentumMin: DEFAULTS.TREND_MOMENTUM_MIN,
        dropGuardPercent: DEFAULTS.DROP_GUARD_PERCENT,
        dropGuardThreshold: '-1.5% in 10m',
      },
      market: {
        dateWAT: state.currentDate, lastPrice: state.lastPrice,
        rollingAvg: getRollingAverage(state.priceHistory),
        rollingAvg10m: getRollingAverage(state.priceHistory.slice(-DEFAULTS.PRICE_WINDOW_10M)),
        referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice,
        cooldownUntil: state.cooldownUntil,
        dropGuard,
        price10mAgo: dropGuard.price10mAgo,
        dropPct10m: dropGuard.dropPct,
      },
      position: {
        inPosition: state.inPosition, entryPrice: state.entryPrice,
        highestPriceSinceEntry: state.highestPriceSinceEntry, trailingActive: state.trailingActive,
        takeProfitPrice: state.takeProfitPrice, stopLossPrice: state.stopLossPrice,
        trailStartPrice: state.trailStartPrice, trailingStopPrice: state.trailingStopPrice,
        purchasedQty: state.purchasedQty,
        trailing,
      },
      liveProfit,
      trailing,
      dropGuard,
      accountBalance,
      statsToday: {
        trades: state.tradesToday,
        wins: state.winsToday, losses: state.lossesToday,
        consecutiveLosses: state.consecutiveLosses, dailyPnlUsdt: state.dailyPnlUsdt,
      },
      dailyReport,
      weeklyReport,
      trades,
      logs: state.logs,
    });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/report/daily', requireAdminAuth, async (req, res) => {
  try {
    const date = req.query.date || state.currentDate || getLagosTimeInfo().dateStr;
    const report = await getDailyReport(date);
    res.json(report);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/report/weekly', requireAdminAuth, async (req, res) => {
  try {
    const report = await getWeeklyReport();
    res.json(report);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/config', requireAdminAuth, async (req, res) => {
  try {
    const { tradeAmountUsdt, maxDailyLossUsdt, requireBounceTick } = req.body || {};
    if (tradeAmountUsdt !== undefined) {
      const amt = Number(tradeAmountUsdt);
      if (!Number.isFinite(amt) || amt < 5) return res.status(400).json({ error: 'tradeAmountUsdt must be a number >= 5.' });
      state.tradeAmountUsdt = Number(amt.toFixed(2));
      state.maxDailyLossUsdt = calcDailyLossFromAmount(state.tradeAmountUsdt);
    }
    if (requireBounceTick !== undefined) state.requireBounceTick = Boolean(requireBounceTick);
    addLog(`Admin updated config: tradeAmountUsdt=$${state.tradeAmountUsdt}, AUTO maxDailyLossUsdt=$${state.maxDailyLossUsdt}, requireBounceTick=${state.requireBounceTick}`);
    await saveStateToDb();
    res.json({ message: 'Configuration updated', tradeAmountUsdt: state.tradeAmountUsdt, maxDailyLossUsdt: state.maxDailyLossUsdt, requireBounceTick: state.requireBounceTick });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/pause', requireAdminAuth, async (req, res) => {
  state.isRunning = false; addLog('Bot PAUSED via Admin Dashboard.'); await saveStateToDb();
  res.json({ message: 'Bot paused', isRunning: state.isRunning });
});

app.post('/api/admin/resume', requireAdminAuth, async (req, res) => {
  state.isRunning = true; addLog('Bot RESUMED via Admin Dashboard.'); await saveStateToDb();
  res.json({ message: 'Bot resumed', isRunning: state.isRunning });
});

app.post('/api/admin/reset-anchor', requireAdminAuth, async (req, res) => {
  try {
    if (state.inPosition) return res.status(400).json({ error: 'Cannot reset anchor while holding an open position.' });
    const price = await fetchLivePrice(); state.lastPrice = price; await setReferencePrice(price);
    res.json({ message: 'Reference price reset', referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/panic-sell', requireAdminAuth, async (req, res) => {
  try {
    if (!state.inPosition) return res.status(400).json({ error: 'No open position to close.' });
    const price = await fetchLivePrice(); state.lastPrice = price; await executeMarketSell(price, 'MANUAL_PANIC_SELL');
    res.json({ message: 'Emergency sell executed', exitPrice: price });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// 9. STARTUP
// ==========================================
const PORT = process.env.PORT || 3000;
initDatabase()
  .then(() => console.log('Neon DB connected'))
  .catch((err) => console.error('Database initialization failed, continuing with in-memory state:', err.message))
  .finally(() => {
    app.listen(PORT, async () => {
      addLog(`Server started on port ${PORT} (${USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE'}) with Neon DB - V7: 10m SMART + DROP GUARD -1.5% | Cooldown 15m FIXED | TP +2.2% | SL -1.0% | Trail +0.8% / -0.4%`);
      await syncBinanceTime();
      runTradingCycle();
      setInterval(runTradingCycle, DEFAULTS.POLL_INTERVAL_MS);
      setInterval(syncBinanceTime, 60 * 60 * 1000);
    });
  });
