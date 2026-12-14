import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import crypto from 'crypto';
import pg from 'pg';
import WebSocket from 'ws';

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
// 1. STRATEGY DEFAULTS - V14.6 DERIV FIXED
// SOL V11 UNCHANGED + SOL TRACKING UNCHANGED
// DERIV: R_100 STREAK 3 REVERSAL + DURATION 3 ticks + STAKE $0.35 FIXED + 1 AT A TIME
// DERIV PRICE: Persistent Public WS api.derivws.com + Ping 30s - NO AppID needed for price
// DERIV TRADE: REST bulk-purchase contract_parameters + accounts + Deriv-App-ID UUID only
// DERIV RESULTS: Contract profit first, balance-diff as backup
// DERIV AFTER TRADE: Clear tick history + Wait 15s before scanning again - EMA REMOVED
// V14.6 NEW: DERIV DAILY PROFIT STOP +$1.00 + DAILY LOSS STOP -$1.80 + WEEKLY REPORT DERIV+SOL+COMBINED
// ==========================================
const DEFAULTS = {
  SYMBOL: 'SOLUSDT',
  TRADE_AMOUNT_USDT: 5.5,
  MIN_TRADE_USDT: 5.10,
  DIP_BUY_PERCENT: 0.005,
  HARD_SELL_1_PERCENT: 0.008,
  HARD_SELL_2_PERCENT: 0.022,
  TAKE_PROFIT_PERCENT: 0.022,
  REQUIRE_BOUNCE_TICK: false,
  PRICE_WINDOW_SIZE: 20,
  PRICE_WINDOW_10M: 20,
  TREND_MIN_EDGE_PERCENT: 0.0005,
  TREND_MAX_EXTEND_PERCENT: 0.008,
  TREND_MOMENTUM_MIN: 0.0002,
  DROP_GUARD_PERCENT: 0.015,
  MIN_PRICE_FLOOR: 56.00,
  MAX_AUTO_BUY_PRICE: 71.00,
  FEE_RATE_PER_SIDE: 0.001,
  MAX_CONSECUTIVE_LOSSES: 4,
  DAILY_LOSS_PERCENT_OF_AMOUNT: 0.08,
  MAX_DAILY_LOSS_USDT: 0.44,
  COOLDOWN_MINUTES: 15,
  POLL_INTERVAL_MS: 30 * 1000,
  TIMEZONE: 'Africa/Lagos',
  DERIV_SYMBOL: 'R_100',
  DERIV_STAKE: Number(process.env.DERIV_STAKE || 0.35),
  DERIV_STREAK: 3,
  DERIV_EMA_PERIOD: 20,
  DERIV_MIN_MOVE: 0.5,
  DERIV_POST_TRADE_WAIT_MS: 15000,
  DERIV_DURATION: 3,
  DERIV_DURATION_UNIT: 't',
  DERIV_MAX_CONSEC_LOSSES: 3,
  DERIV_DAILY_LOSS: 1.80,
  DERIV_DAILY_PROFIT: 1.00,
  DERIV_COOLDOWN_MINUTES: 15,
  DERIV_POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};

const DERIV_TOKEN = process.env.DERIV_TOKEN || '';
const DERIV_MODE = (process.env.DERIV_MODE || 'demo').toLowerCase();
const DERIV_APP_ID = process.env.DERIV_APP_ID || '';
const DERIV_ACCOUNT_ID = process.env.DERIV_ACCOUNT_ID || '';
const DERIV_REST_BASE = (process.env.DERIV_REST_BASE || 'https://api.derivws.com').replace(/\/+$/, '');
// V14.3 FIX: New public WS, NO AppID in URL - this is the one that connected before
const DERIV_PUBLIC_WS_URL = 'wss://api.derivws.com/trading/v1/options/ws/public';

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
  hardSell1Price: null,
  hardSell2Price: null,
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
  adaptiveMode: 'DIP_0.5',
  lastTradeOutcome: null,
};

let deriv = {
  isRunning: true,
  enabled: !!DERIV_TOKEN,
  connected: false,
  loginid: null,
  balance: 0,
  currency: 'USD',
  lastPrice: null,
  priceHistory: [],
  referencePrice: null,
  ema20: null,
  inTrade: false,
  currentContractId: null,
  currentType: null,
  currentStake: DEFAULTS.DERIV_STAKE,
  tradesToday: 0,
  winsToday: 0,
  lossesToday: 0,
  consecutiveLosses: 0,
  dailyPnl: 0,
  currentDate: '',
  cooldownUntil: null,
  lastResult: null,
  lastTickAt: null,
  lastSignal: null,
  lastPollAt: null,
  lastPollError: null,
  pollCount: 0,
  dailyStoppedReason: null,
};

function calcDailyLossFromAmount(amountUsdt) {
  return Number((amountUsdt * DEFAULTS.DAILY_LOSS_PERCENT_OF_AMOUNT).toFixed(2));
}

// ==========================================
// 4. DATABASE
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
  await db.query(`
    CREATE TABLE IF NOT EXISTS deriv_state (
      id INTEGER PRIMARY KEY,
      data JSONB NOT NULL,
      updated_at TIMESTAMPTZ DEFAULT NOW()
    );
  `);
  await db.query(`
    CREATE TABLE IF NOT EXISTS deriv_trades (
      id SERIAL PRIMARY KEY,
      trade_number INTEGER,
      trade_date TEXT,
      symbol TEXT,
      type TEXT,
      stake DOUBLE PRECISION,
      entry_price DOUBLE PRECISION,
      exit_price DOUBLE PRECISION,
      pnl DOUBLE PRECISION,
      outcome TEXT,
      contract_id TEXT,
      closed_at TIMESTAMPTZ DEFAULT NOW()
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
      adaptiveMode: 'DIP_0.5',
      lastTradeOutcome: res.rows[0].data.lastTradeOutcome || null,
      trailingActive: false,
      stopLossPrice: null,
      trailingStopPrice: null,
      trailStartPrice: null,
      hardSell1Price: res.rows[0].data.entryPrice ? Number((res.rows[0].data.entryPrice * (1 + DEFAULTS.HARD_SELL_1_PERCENT)).toFixed(4)) : null,
      hardSell2Price: res.rows[0].data.entryPrice ? Number((res.rows[0].data.entryPrice * (1 + DEFAULTS.HARD_SELL_2_PERCENT)).toFixed(4)) : null,
      takeProfitPrice: res.rows[0].data.entryPrice ? Number((res.rows[0].data.entryPrice * (1 + DEFAULTS.HARD_SELL_2_PERCENT)).toFixed(4)) : null,
    };
  } else {
    state.maxDailyLossUsdt = calcDailyLossFromAmount(state.tradeAmountUsdt);
    await saveStateToDb();
  }

  const dr = await db.query('SELECT data FROM deriv_state WHERE id = 1');
  if (dr.rows.length > 0 && dr.rows[0].data) {
    deriv = {
      ...deriv,
      ...dr.rows[0].data,
      priceHistory: [],
      ema20: null,
      inTrade: false,
      currentContractId: null,
      connected: false,
      referencePrice: null,
      cooldownUntil: null,
      dailyStoppedReason: dr.rows[0].data.dailyStoppedReason || null,
    };
  } else {
    await saveDerivToDb();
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

async function saveDerivToDb() {
  try {
    const copy = { ...deriv, priceHistory: [] };
    await db.query(
      `INSERT INTO deriv_state (id, data, updated_at) VALUES (1, $1::jsonb, NOW())
       ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW();`,
      [JSON.stringify(copy)]
    );
  } catch (err) {
    console.error('Failed saving Deriv state:', err.message);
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

async function insertDerivTrade(record) {
  try {
    const r = await db.query(
      `INSERT INTO deriv_trades
        (trade_number, trade_date, symbol, type, stake, entry_price, exit_price, pnl, outcome, contract_id, closed_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) RETURNING id;`,
      [record.tradeNumber, record.date, record.symbol, record.type, record.stake, record.entryPrice, record.exitPrice, record.pnl, record.outcome, record.contractId, record.closedAt]
    );
    return r.rows[0]?.id || null;
  } catch (err) {
    console.error('Failed inserting Deriv trade:', err.message);
    return null;
  }
}

async function updateDerivTradeResult(dbId, pnl, outcome, exitPrice) {
  if (!dbId) return;
  try {
    await db.query(
      `UPDATE deriv_trades SET pnl=$1, outcome=$2, exit_price=$3 WHERE id=$4;`,
      [pnl, outcome, exitPrice, dbId]
    );
  } catch (err) {
    console.error('Failed updating Deriv trade result:', err.message);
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

async function getRecentDerivTrades(limit = 50) {
  const res = await db.query(
    `SELECT id, trade_number AS "tradeNumber", trade_date AS "date", symbol, type, stake,
      entry_price AS "entryPrice", exit_price AS "exitPrice", pnl, outcome, contract_id AS "contractId", closed_at AS "closedAt"
     FROM deriv_trades ORDER BY id DESC LIMIT $1;`,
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

async function getDerivDailyReport(dateStr) {
  const res = await db.query(
    `SELECT COUNT(*)::int AS trades, COALESCE(SUM(pnl),0)::float AS total_pnl,
      COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins,
      COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses
     FROM deriv_trades WHERE trade_date = $1 AND outcome IN ('WIN','LOSS');`,
    [dateStr]
  );
  const r = res.rows[0];
  return {
    date: dateStr,
    trades: r.trades,
    wins: r.wins,
    losses: r.losses,
    winRate: r.trades ? Number(((r.wins / r.trades) * 100).toFixed(1)) : 0,
    totalPnl: Number(r.total_pnl.toFixed(4)),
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

// V14.6 NEW: Deriv Weekly Report
async function getDerivWeeklyReport() {
  const res = await db.query(
    `SELECT trade_date AS date, COUNT(*)::int AS trades,
      COALESCE(SUM(pnl),0)::float AS total_pnl,
      COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins,
      COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses
     FROM deriv_trades
     WHERE trade_date >= TO_CHAR((NOW() AT TIME ZONE 'Africa/Lagos') - INTERVAL '6 days', 'YYYY-MM-DD')
       AND outcome IN ('WIN','LOSS')
     GROUP BY trade_date ORDER BY trade_date ASC;`
  );
  const days = res.rows.map((d) => ({
    date: d.date,
    trades: d.trades,
    wins: d.wins,
    losses: d.losses,
    winRate: d.trades ? Number(((d.wins / d.trades) * 100).toFixed(1)) : 0,
    totalPnl: Number(d.total_pnl.toFixed(4)),
    verdict: d.total_pnl > 0 ? 'WIN DAY' : d.total_pnl < 0 ? 'LOSS DAY' : 'BREAKEVEN',
  }));
  const totalPnl = days.reduce((a, d) => a + d.totalPnl, 0);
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
      totalPnl: Number(totalPnl.toFixed(4)),
      verdict: totalPnl > 0 ? 'WIN WEEK' : totalPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK',
    },
  };
}

// V14.6 NEW: Combined Weekly Report SOL + Deriv
async function getCombinedWeeklyReport() {
  const sol = await getWeeklyReport();
  const derivW = await getDerivWeeklyReport();
  const byDate = {};
  for (const d of sol.days) {
    byDate[d.date] = { date: d.date, solTrades: d.trades, solWins: d.wins, solLosses: d.losses, solPnl: d.totalPnlUsdt, derivTrades: 0, derivWins: 0, derivLosses: 0, derivPnl: 0 };
  }
  for (const d of derivW.days) {
    if (!byDate[d.date]) byDate[d.date] = { date: d.date, solTrades: 0, solWins: 0, solLosses: 0, solPnl: 0, derivTrades: 0, derivWins: 0, derivLosses: 0, derivPnl: 0 };
    byDate[d.date].derivTrades = d.trades;
    byDate[d.date].derivWins = d.wins;
    byDate[d.date].derivLosses = d.losses;
    byDate[d.date].derivPnl = d.totalPnl;
  }
  const days = Object.values(byDate).sort((a, b) => a.date.localeCompare(b.date)).map((d) => ({
    ...d,
    totalTrades: d.solTrades + d.derivTrades,
    totalWins: d.solWins + d.derivWins,
    totalLosses: d.solLosses + d.derivLosses,
    combinedPnl: Number((d.solPnl + d.derivPnl).toFixed(4)),
  }));
  const combinedPnl = Number((sol.summary.totalPnlUsdt + derivW.summary.totalPnl).toFixed(4));
  const totalTrades = sol.summary.totalTrades + derivW.summary.totalTrades;
  const totalWins = sol.summary.totalWins + derivW.summary.totalWins;
  return {
    period: 'Last 7 Days',
    days,
    sol,
    deriv: derivW,
    summary: {
      totalTrades,
      totalWins,
      totalLosses: totalTrades - totalWins,
      winRate: totalTrades ? Number(((totalWins / totalTrades) * 100).toFixed(1)) : 0,
      solPnl: sol.summary.totalPnlUsdt,
      derivPnl: derivW.summary.totalPnl,
      combinedPnl,
      verdict: combinedPnl > 0 ? 'WIN WEEK' : combinedPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK',
    },
  };
}

// ==========================================
// 5. HELPERS
// ==========================================
function addLog(message) {
  const timestamp = new Date().toLocaleString('en-GB', { timeZone: DEFAULTS.TIMEZONE });
  const entry = `[${timestamp} WAT] ${message}`;
  console.log(entry);
  state.logs.unshift(entry);
  if (state.logs.length > 100) state.logs.pop();
  db.query('INSERT INTO bot_logs (message) VALUES ($1)', [entry]).catch(() => {});
}

function addDerivLog(message) {
  addLog(`[DERIV R_100] ${message}`);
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

// V14.5: EMA REMOVED FOR DERIV - kept as stub for backward compat, always returns null
function calcDerivEMA20(prices, prevEma) {
  return null;
}

function getAdaptiveLabel() {
  return 'DIP BUY -0.5% FROM LAST SELL + DROP GUARD -1.5% + FLOOR $56 + CEILING $71 AUTO ONLY + NOTIONAL FIX';
}

function getFloorGuard(livePrice) {
  const blocked = Number(livePrice) <= DEFAULTS.MIN_PRICE_FLOOR;
  return {
    blocked,
    floor: DEFAULTS.MIN_PRICE_FLOOR,
    priceNow: Number(livePrice),
    reason: blocked ? `SOL $${Number(livePrice).toFixed(4)} <= $${DEFAULTS.MIN_PRICE_FLOOR.toFixed(2)} Floor - DO NOT BUY, too low` : 'Floor Guard OK - Price above $56',
  };
}

function getCeilingGuard(livePrice) {
  const blocked = Number(livePrice) > DEFAULTS.MAX_AUTO_BUY_PRICE;
  return {
    blocked,
    ceiling: DEFAULTS.MAX_AUTO_BUY_PRICE,
    priceNow: Number(livePrice),
    reason: blocked ? `SOL $${Number(livePrice).toFixed(4)} > $${DEFAULTS.MAX_AUTO_BUY_PRICE.toFixed(2)} Ceiling - AUTO BUY BLOCKED, too high` : 'Ceiling Guard OK - Price at or below $71',
  };
}

function getDropGuard(livePrice) {
  const history = state.priceHistory || [];
  if (history.length < 10) {
    return { blocked: false, dropPct: 0, price10mAgo: null, priceNow: livePrice, reason: 'Not enough 10m data yet' };
  }
  const idx10mAgo = history.length >= 20 ? history.length - 20 : 0;
  const price10mAgo = Number(history[idx10mAgo]);
  const priceNow = Number(livePrice);
  if (!price10mAgo || !priceNow) return { blocked: false, dropPct: 0, price10mAgo, priceNow };
  const dropPct = Number((((priceNow - price10mAgo) / price10mAgo) * 100).toFixed(3));
  const blocked = dropPct < -(DEFAULTS.DROP_GUARD_PERCENT * 100);
  return { blocked, dropPct, price10mAgo, priceNow, reason: blocked ? 'Price dropped more than -1.5% in 10m' : 'Drop Guard OK' };
}

function getHardSellInfo() {
  if (!state.inPosition || !state.entryPrice || !state.purchasedQty) {
    return {
      hardSell1Price: null, hardSell1ProfitGross: null, hardSell1ProfitNet: null,
      hardSell2Price: null, hardSell2ProfitGross: null, hardSell2ProfitNet: null,
      trailingActive: false, trailingStopPrice: null,
      distanceToHardSell1Usdt: null, distanceToHardSell1Percent: null,
      hardSell1Text: 'No position', hardSell2Text: 'No position',
      trailStartPrice: null, trailStartProfitGross: null, trailStartProfitNet: null,
      trailingStopProfitGross: null, trailingStopProfitNet: null,
      trailStartText: 'NO TRAIL - 2x HARD SELL', trailStopText: 'NO TRAIL - 2x HARD SELL',
    };
  }
  const entry = Number(state.entryPrice);
  const qty = Number(state.purchasedQty);
  const hs1 = Number((entry * (1 + DEFAULTS.HARD_SELL_1_PERCENT)).toFixed(4));
  const hs2 = Number((entry * (1 + DEFAULTS.HARD_SELL_2_PERCENT)).toFixed(4));
  const calcNet = (exitPrice) => {
    const gross = (exitPrice - entry) * qty;
    const fees = (entry * qty + exitPrice * qty) * DEFAULTS.FEE_RATE_PER_SIDE;
    return { gross: Number(gross.toFixed(4)), net: Number((gross - fees).toFixed(4)) };
  };
  const at1 = calcNet(hs1);
  const at2 = calcNet(hs2);
  const now = Number(state.lastPrice || entry);
  return {
    hardSell1Price: hs1, hardSell1ProfitGross: at1.gross, hardSell1ProfitNet: at1.net,
    hardSell2Price: hs2, hardSell2ProfitGross: at2.gross, hardSell2ProfitNet: at2.net,
    trailingActive: false, trailingStopPrice: null,
    distanceToHardSell1Usdt: Number(((hs1 - now) * qty).toFixed(4)),
    distanceToHardSell1Percent: Number((((hs1 - now) / entry) * 100).toFixed(3)),
    hardSell1Text: `HARD SELL 1 at $${hs1} (+0.8%) - Need +$${Math.max(0, (hs1 - now)).toFixed(4)} more`,
    hardSell2Text: `HARD SELL 2 at $${hs2} (+2.2%)`,
    trailStartPrice: hs1, trailStartProfitGross: at1.gross, trailStartProfitNet: at1.net,
    trailingStopProfitGross: null, trailingStopProfitNet: null,
    trailStartText: `HARD SELL 1 at $${hs1} (+0.8%) - SELL IMMEDIATELY`,
    trailStopText: 'NO TRAIL - NO PULLBACK',
  };
}

function getTrailingInfo() {
  return getHardSellInfo();
}

async function resetDailyStats(newDateStr) {
  if (state.currentDate) {
    try {
      const y = await getDailyReport(state.currentDate);
      addLog(`DAILY REPORT SOL ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnlUsdt} | ${y.verdict}`);
    } catch (e) {}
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
  state.adaptiveMode = 'DIP_0.5';
  state.lastTradeOutcome = null;
  addLog(`New trading day initialized (${newDateStr}). Daily counters reset. Total Amount: $${state.tradeAmountUsdt} | Auto Daily Loss Limit: $${state.maxDailyLossUsdt} | Mode: DIP BUY -0.5% FROM LAST SELL + DROP GUARD -1.5% + FLOOR $56 + CEILING $71 AUTO ONLY | Cooldown: 15m | HARD SELL +0.8% | NO SL | NO TRAIL`);
  await saveStateToDb();
}

async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) {
    try {
      const y = await getDerivDailyReport(deriv.currentDate);
      addDerivLog(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`);
    } catch (e) {}
  }
  deriv.currentDate = newDateStr;
  deriv.tradesToday = 0;
  deriv.winsToday = 0;
  deriv.lossesToday = 0;
  deriv.consecutiveLosses = 0;
  deriv.dailyPnl = 0;
  deriv.cooldownUntil = null;
  deriv.referencePrice = null;
  deriv.priceHistory = [];
  deriv.ema20 = null;
  deriv.dailyStoppedReason = null;
  addDerivLog(`New day (${newDateStr}). Deriv reset. Stake: $${DEFAULTS.DERIV_STAKE} Daily Profit: +$${DEFAULTS.DERIV_DAILY_PROFIT} Daily Loss Limit: -$${DEFAULTS.DERIV_DAILY_LOSS}`);
  await saveDerivToDb();
}

async function setReferencePrice(price) {
  state.referencePrice = price;
  state.buyTargetPrice = Number((price * (1 - DEFAULTS.DIP_BUY_PERCENT)).toFixed(4));
  addLog(`Reference price set to $${price.toFixed(4)} | Next DIP BUY target: $${state.buyTargetPrice} (-0.5% from here) | Drop Guard: -1.5% in 10m`);
  await saveStateToDb();
}

async function updateTrailingReference(livePrice) {
  return;
}

async function isUptrend(livePrice) {
  return true;
}

// ==========================================
// 5b. LIVE PROFIT + BALANCE
// ==========================================
function calcLiveProfit() {
  const dailyClosed = Number(state.dailyPnlUsdt || 0);
  const trailing = getHardSellInfo();
  if (!state.inPosition || !state.entryPrice || !state.lastPrice || !state.purchasedQty) {
    return {
      status: 'WAITING',
      statusText: 'Waiting for Dip -0.5%...',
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
      panicText: 'No position - waiting for DIP -0.5% from last sell',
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
  const hs1 = Number(state.hardSell1Price || 0);
  let panicLevel = 'GREEN';
  let panicText = 'HOLD - In profit, fees covered';
  if (net < 0) {
    panicLevel = 'YELLOW';
    panicText = 'WATCH - In loss, NO SL - will hold until HARD SELL 1 or manual sell';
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
    distanceToSlUsdt: null,
    distanceToSlPercent: null,
    stopLossPrice: null,
    takeProfitPrice: Number(state.hardSell2Price || 0),
    hardSell1Price: hs1,
    hardSell2Price: Number(state.hardSell2Price || 0),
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
// 6. BINANCE EXCHANGE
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

async function executeMarketBuy(currentPrice, source = 'AUTO') {
  const dashboardAmount = Number(state.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT);
  const freeUsdt = await getUsdtAvailableBalance();
  const amountUsdt = Number(Math.min(dashboardAmount, freeUsdt * 0.99).toFixed(2));
  if (amountUsdt < DEFAULTS.MIN_TRADE_USDT) {
    throw new Error(`Trade amount $${amountUsdt.toFixed(2)} < minimum $${DEFAULTS.MIN_TRADE_USDT}. Increase Total Amount in dashboard or top up USDT. Free: $${freeUsdt.toFixed(2)} | Dashboard: $${dashboardAmount.toFixed(2)}`);
  }
  if (source === 'MANUAL') {
    addLog(`MANUAL BUY pressed - Buying $${amountUsdt.toFixed(2)} of ${DEFAULTS.SYMBOL} @ ~$${currentPrice.toFixed(4)} (Dashboard: $${dashboardAmount.toFixed(2)} | Free USDT: $${freeUsdt.toFixed(2)}) | BYPASSED: Ceiling $71, Drop Guard, Dip, Cooldown | STILL RESPECTED: Floor $56`);
  } else {
    addLog(`DIP -0.5% + DROP GUARD OK + FLOOR OK + CEILING OK - Buying $${amountUsdt.toFixed(2)} of ${DEFAULTS.SYMBOL} @ ~$${currentPrice.toFixed(4)} (Dashboard: $${dashboardAmount.toFixed(2)} | Free USDT: $${freeUsdt.toFixed(2)}) | Last Sell: $${state.referencePrice} | Dip Target: $${state.buyTargetPrice}...`);
  }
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
  state.hardSell1Price = Number((state.entryPrice * (1 + DEFAULTS.HARD_SELL_1_PERCENT)).toFixed(4));
  state.hardSell2Price = Number((state.entryPrice * (1 + DEFAULTS.HARD_SELL_2_PERCENT)).toFixed(4));
  state.takeProfitPrice = state.hardSell2Price;
  state.stopLossPrice = null;
  state.trailStartPrice = null;
  state.trailingStopPrice = null;
  addLog(`${source === 'MANUAL' ? 'MANUAL ' : ''}BOUGHT ${sellableQty} SOL @ ACTUAL $${state.entryPrice.toFixed(4)} (ticker was $${currentPrice.toFixed(4)}) | HARD SELL 1: $${state.hardSell1Price} (+0.8%) | HARD SELL 2: $${state.hardSell2Price} (+2.2%) | NO SL | NO TRAIL | Cooldown after sell: 15m`);
  await saveStateToDb();
}

async function clearStuckPosition(currentPrice, reasonSuffix) {
  const entryRef = state.entryPrice || currentPrice;
  const qty = Number(state.purchasedQty || 0);
  const grossPnl = (currentPrice - entryRef) * qty;
  const estimatedFees = (entryRef * qty + currentPrice * qty) * DEFAULTS.FEE_RATE_PER_SIDE;
  const netPnl = Number((grossPnl - estimatedFees).toFixed(4));
  state.tradesToday += 1;
  state.dailyPnlUsdt = Number((state.dailyPnlUsdt + netPnl).toFixed(4));
  if (netPnl >= 0) { state.winsToday += 1; state.consecutiveLosses = 0; } else { state.lossesToday += 1; state.consecutiveLosses += 1; }
  await insertTradeToDb({ tradeNumber: state.tradesToday, date: state.currentDate, entryPrice: entryRef, exitPrice: Number(currentPrice.toFixed(4)), qty, pnlUsdt: netPnl, outcome: netPnl >= 0 ? 'WIN' : 'LOSS', reason: reasonSuffix, closedAt: new Date().toISOString() });
  state.lastTradeOutcome = netPnl >= 0 ? 'WIN' : 'LOSS';
  state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null;
  state.trailingActive = false; state.takeProfitPrice = null; state.stopLossPrice = null; state.trailStartPrice = null; state.trailingStopPrice = null; state.hardSell1Price = null; state.hardSell2Price = null; state.purchasedQty = 0;
  state.referencePrice = Number(currentPrice.toFixed(4));
  state.buyTargetPrice = Number((currentPrice * (1 - DEFAULTS.DIP_BUY_PERCENT)).toFixed(4));
  state.cooldownUntil = Date.now() + DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
  await saveStateToDb();
}

async function executeMarketSell(currentPrice, reason) {
  addLog(`Closing position (${reason}) at ~$${currentPrice.toFixed(4)}...`);
  const solBal = await getSolAvailableBalance();
  const qtyToSell = Math.floor(solBal * 1000) / 1000;
  if (qtyToSell <= 0) {
    addLog('Warning: No SOL balance found to sell. Resetting position state.');
    state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null;
    state.trailingActive = false; state.takeProfitPrice = null; state.stopLossPrice = null; state.trailStartPrice = null; state.trailingStopPrice = null; state.hardSell1Price = null; state.hardSell2Price = null; state.purchasedQty = 0;
    await saveStateToDb();
    return;
  }
  const notional = qtyToSell * currentPrice;
  if (notional < 5.10) {
    addLog(`NOTIONAL TOO SMALL: ${qtyToSell} SOL x $${currentPrice.toFixed(4)} = $${notional.toFixed(2)} < $5.10 min. Binance will reject. Auto-clearing dust position instead of staying stuck.`);
    await clearStuckPosition(currentPrice, reason + ' + DUST_CLEARED_NOTIONAL');
    addLog(`DUST CLEARED: Position cleared without Binance order because value $${notional.toFixed(2)} < $5.10. Bot is now FREE. Next DIP BUY: $${state.buyTargetPrice}`);
    return;
  }
  try {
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
    const record = { tradeNumber: state.tradesToday, date: state.currentDate, entryPrice: entryRef, exitPrice: actualExitPrice, qty: qtyToSell, pnlUsdt: netPnl, outcome: isWin ? 'WIN' : 'LOSS', reason, closedAt: new Date().toISOString() };
    await insertTradeToDb(record);
    addLog(`SOLD ${qtyToSell} SOL @ ACTUAL $${actualExitPrice.toFixed(4)} | ${record.outcome} ($${netPnl} net) | Daily PnL: $${state.dailyPnlUsdt}`);
    state.lastTradeOutcome = record.outcome;
    state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null;
    state.trailingActive = false; state.takeProfitPrice = null; state.stopLossPrice = null; state.trailStartPrice = null; state.trailingStopPrice = null; state.hardSell1Price = null; state.hardSell2Price = null; state.purchasedQty = 0;
    state.referencePrice = actualExitPrice;
    state.buyTargetPrice = Number((actualExitPrice * (1 - DEFAULTS.DIP_BUY_PERCENT)).toFixed(4));
    state.cooldownUntil = Date.now() + DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
    addLog(`Cooldown WATCH active for 15m - FIXED. Reference = Last Sell $${state.referencePrice} | Next DIP BUY target: $${state.buyTargetPrice} (-0.5%)`);
    await saveStateToDb();
  } catch (err) {
    if (err.message.includes('NOTIONAL') || err.message.includes('Filter failure') || err.message.includes('LOT_SIZE') || err.message.includes('MIN_NOTIONAL')) {
      addLog(`Binance rejected sell (${err.message}). Auto-clearing stuck position so bot can continue.`);
      await clearStuckPosition(currentPrice, reason + ' + AUTO_CLEARED_FILTER');
      return;
    }
    throw err;
  }
}

// ==========================================
// 6b. DERIV ENGINE - V14.6 STREAK 3 REVERSAL + 3 TICKS - EMA REMOVED
// ==========================================
let derivPublicWs = null;
let derivPublicReconnect = null;

function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  addDerivLog(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL} (no auth, no AppID)`);
  try {
    derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL);
  } catch (e) {
    addDerivLog('Public WS create fail: ' + e.message);
    schedulePublicReconnect();
    return;
  }
  derivPublicWs.on('open', () => {
    addDerivLog(`Public WS open - subscribing R_100 ticks ONLY`);
    try {
      derivPublicWs.send(JSON.stringify({ ticks: 'R_100', subscribe: 1, req_id: 1 }));
    } catch (e) {
      addDerivLog('Subscribe fail: ' + e.message);
    }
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
  derivPublicWs.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || 'R_100';
      if (sym !== 'R_100') return;
      const price = Number(msg.tick.quote);
      if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1;
      deriv.lastPollAt = Date.now();
      deriv.lastPollError = null;
      deriv.connected = true;
      onDerivPrice(price);
    }
    if (msg.error) {
      addDerivLog(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
    }
  });
  derivPublicWs.on('close', (code, reason) => {
    if (derivPublicWs && derivPublicWs._keepalive) {
      clearInterval(derivPublicWs._keepalive);
      derivPublicWs._keepalive = null;
    }
    deriv.connected = false;
    derivPublicWs = null;
    addDerivLog(`Public WS closed code:${code} reason:${String(reason).slice(0, 100)} - reconnect in 10s`);
    schedulePublicReconnect(10000);
  });
  derivPublicWs.on('error', (err) => {
    addDerivLog(`Public WS error: ${err.message}`);
  });
}

function schedulePublicReconnect(delay = 10000) {
  if (derivPublicReconnect) return;
  derivPublicReconnect = setTimeout(() => {
    derivPublicReconnect = null;
    derivPublicWs = null;
    connectDerivPublic();
  }, delay);
}

// ---- DERIV BALANCE FOR RESULTS TRACKING ----
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [
    data.balance, data.data?.balance, data.data?.amount, data.account?.balance,
    data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance,
    data.data?.balance_amount, data.result?.balance,
  ];
  for (const c of cand) {
    const n = Number(c);
    if (Number.isFinite(n) && n >= 0) return n;
  }
  if (Array.isArray(data.data)) {
    for (const a of data.data) {
      const n = Number(a?.balance);
      if (Number.isFinite(n)) return n;
    }
  }
  if (Array.isArray(data.accounts)) {
    for (const a of data.accounts) {
      if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) {
        const n = Number(a.balance);
        if (Number.isFinite(n)) return n;
      }
    }
    const n = Number(data.accounts[0]?.balance);
    if (Number.isFinite(n)) return n;
  }
  return null;
}

async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) return null;
  const urls = [
    `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`,
    `${DERIV_REST_BASE}/trading/v1/options/accounts`,
  ];
  for (const url of urls) {
    try {
      const res = await fetch(url, {
        headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': DERIV_APP_ID, 'Content-Type': 'application/json' },
        signal: AbortSignal.timeout(8000),
      });
      const text = await res.text();
      let data = {};
      try { data = JSON.parse(text); } catch {}
      if (!res.ok) continue;
      const bal = extractDerivBalance(data);
      if (bal !== null) {
        deriv.balance = bal;
        const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency;
        if (cur) deriv.currency = cur;
        return bal;
      }
    } catch {}
  }
  return null;
}

async function derivRestBuy(contractType, tickPrice) {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  if (!DERIV_APP_ID) throw new Error('Missing DERIV_APP_ID env - set UUID from developers.deriv.com');
  const modePath = DERIV_MODE === 'live' ? 'real' : 'demo';
  const url = `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-purchase/${modePath}`;
  const body = {
    contract_parameters: {
      amount: DEFAULTS.DERIV_STAKE,
      basis: 'stake',
      contract_type: contractType,
      currency: deriv.currency || 'USD',
      underlying_symbol: DEFAULTS.DERIV_SYMBOL,
      duration: DEFAULTS.DERIV_DURATION,
      duration_unit: DEFAULTS.DERIV_DURATION_UNIT,
    },
    accounts: [{ account_id: DERIV_ACCOUNT_ID, token: DERIV_TOKEN }],
  };
  const res = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'Deriv-App-ID': DERIV_APP_ID,
    },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  let data = {};
  try { data = JSON.parse(text); } catch { data = {}; }
  if (!res.ok) {
    const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300);
    throw new Error(`Bulk-purchase HTTP ${res.status}: ${msg}`);
  }
  return data;
}

function extractContractResult(data) {
  if (!data || typeof data !== 'object') return null;
  const list = data.contracts || data.results || data.data?.contracts || data.data || [];
  const c = Array.isArray(list) ? list[0] : list;
  if (!c || typeof c !== 'object') return null;
  const id = c.contract_id || c.id || c.contractId || c.data?.contract_id || String(Date.now());
  const pnlRaw = c.profit ?? c.pnl ?? c.net_profit ?? c.profit_loss ?? null;
  const pnl = pnlRaw !== null && pnlRaw !== undefined ? Number(pnlRaw) : NaN;
  const buyPrice = Number(c.buy_price ?? c.stake ?? c.amount ?? DEFAULTS.DERIV_STAKE);
  const sellPrice = Number(c.sell_price ?? c.payout ?? c.exit_price ?? buyPrice + (Number.isFinite(pnl) ? pnl : 0));
  const isSold = c.is_sold === true || c.status === 'sold' || c.status === 'won' || c.status === 'lost' || Number.isFinite(pnl);
  return { id, pnl: Number.isFinite(pnl) ? pnl : null, buyPrice, sellPrice, isSold, raw: c };
}

// V14.5: After any trade closes -> Clear tick history + Wait 15s - EMA REMOVED
function derivClearAfterTrade() {
  deriv.priceHistory = [];
  deriv.ema20 = null;
  deriv.referencePrice = null;
  const waitUntil = Date.now() + DEFAULTS.DERIV_POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) {
    deriv.cooldownUntil = waitUntil;
  }
  addDerivLog(`Cleared tick history after trade - waiting 15s before scanning again`);
}

async function derivSettleTrade(contractType, tickPrice, buyData, balanceBefore, dbTradeId, tradeNumber) {
  const first = extractContractResult(buyData);
  const contractId = first ? first.id : String(Date.now());
  addDerivLog(`Bought ${contractType} Contract ${contractId} | Waiting for settle to track result...`);
  let pnl = null;
  let balanceAfter = null;
  // FIX: Contract profit is source of truth, balance-diff is backup only
  if (first && first.isSold && first.pnl !== null) {
    pnl = Number(first.pnl.toFixed(4));
    balanceAfter = await derivFetchBalance();
  } else {
    // Contract not yet settled in buy response - wait for duration + buffer then check balance
    await new Promise((r) => setTimeout(r, 12000));
    for (let i = 0; i < 3; i++) {
      balanceAfter = await derivFetchBalance();
      if (balanceAfter !== null) break;
      await new Promise((r) => setTimeout(r, 3000));
    }
    if (balanceBefore !== null && balanceAfter !== null) {
      pnl = Number((balanceAfter - balanceBefore).toFixed(4));
    }
  }
  if (pnl === null) {
    addDerivLog(`Trade ${contractId} finished but balance fetch failed - kept as PLACED, NOT counted. Check Deriv app. Balance before: ${balanceBefore}`);
    deriv.lastResult = { type: contractType, pnl: null, outcome: 'PLACED', entry: tickPrice, contractId: String(contractId), at: new Date().toISOString() };
    await updateDerivTradeResult(dbTradeId, 0, 'PLACED', deriv.lastPrice || tickPrice);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    derivClearAfterTrade();
    await saveDerivToDb();
    return;
  }
  const win = pnl > 0;
  const outcome = win ? 'WIN' : 'LOSS';
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
  if (win) { deriv.winsToday += 1; deriv.consecutiveLosses = 0; }
  else { deriv.lossesToday += 1; deriv.consecutiveLosses += 1; }
  deriv.lastResult = { type: contractType, pnl, outcome, entry: tickPrice, exit: deriv.lastPrice || tickPrice, contractId: String(contractId), balanceBefore, balanceAfter, at: new Date().toISOString() };
  await updateDerivTradeResult(dbTradeId, pnl, outcome, deriv.lastPrice || tickPrice);
  addDerivLog(`${outcome} ${contractType} | PnL $${pnl} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DEFAULTS.DERIV_MAX_CONSEC_LOSSES) {
    deriv.cooldownUntil = Date.now() + DEFAULTS.DERIV_COOLDOWN_MINUTES * 60 * 1000;
    addDerivLog(`3 losses in a row - Deriv PAUSED 15m`);
  }
  // V14.6: Daily Profit Stop +$1.00
  if (deriv.dailyPnl >= DEFAULTS.DERIV_DAILY_PROFIT) {
    deriv.dailyStoppedReason = 'PROFIT';
    addDerivLog(`Daily profit +$${DEFAULTS.DERIV_DAILY_PROFIT} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today - PROFIT LOCKED`);
  }
  // V14.6: Daily Loss Stop -$1.80
  if (deriv.dailyPnl <= -Math.abs(DEFAULTS.DERIV_DAILY_LOSS)) {
    deriv.dailyStoppedReason = 'LOSS';
    addDerivLog(`Daily loss -$${DEFAULTS.DERIV_DAILY_LOSS} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today`);
  }
  deriv.inTrade = false;
  deriv.currentContractId = null;
  deriv.currentType = null;
  await saveDerivToDb();
}

async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) return;
  deriv.inTrade = true;
  deriv.currentType = contractType;
  await saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    addDerivLog(`${contractType === 'CALL' ? 'BUY UP (CALL)' : 'BUY DOWN (PUT)'} | Stake $${DEFAULTS.DERIV_STAKE} | R_100 @ ${tickPrice} | 3 ticks | REST bulk-purchase | Bal before: ${balanceBefore ?? 'unknown'}`);
    const data = await derivRestBuy(contractType, tickPrice);
    const c = extractContractResult(data);
    deriv.currentContractId = c ? c.id : String(Date.now());
    deriv.tradesToday += 1;
    const tradeNumber = deriv.tradesToday;
    const dbTradeId = await insertDerivTrade({
      tradeNumber,
      date: deriv.currentDate || getLagosTimeInfo().dateStr,
      symbol: DEFAULTS.DERIV_SYMBOL,
      type: contractType,
      stake: DEFAULTS.DERIV_STAKE,
      entryPrice: tickPrice,
      exitPrice: tickPrice,
      pnl: 0,
      outcome: 'PLACED',
      contractId: String(deriv.currentContractId),
      closedAt: new Date().toISOString(),
    });
    await derivSettleTrade(contractType, tickPrice, data, balanceBefore, dbTradeId, tradeNumber);
  } catch (e) {
    addDerivLog(`Trade fail: ${e.message}`);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    deriv.cooldownUntil = Date.now() + 30 * 1000;
    await saveDerivToDb();
  }
}

// V14.5: STREAK 3 REVERSAL - 3 UP -> BUY DOWN, 3 DOWN -> BUY UP - NO EMA
async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price;
  deriv.lastTickAt = Date.now();
  deriv.priceHistory.push(price);
  if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = getLagosTimeInfo();
  if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
  if (!deriv.enabled || !deriv.isRunning || !state.isRunning) return;
  if (deriv.inTrade) return;
  // FIX: Cooldown expiry resets consecutive losses - was stuck at 3 all day before
  if (deriv.cooldownUntil && Date.now() >= deriv.cooldownUntil) {
    deriv.cooldownUntil = null;
    deriv.consecutiveLosses = 0;
    await saveDerivToDb();
  }
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  // V14.6: Daily Profit / Loss Stop - Deriv stopped for today, SOL keeps running
  if (deriv.dailyStoppedReason) return;
  if (deriv.dailyPnl >= DEFAULTS.DERIV_DAILY_PROFIT) return;
  if (deriv.dailyPnl <= -Math.abs(DEFAULTS.DERIV_DAILY_LOSS)) return;
  if (deriv.consecutiveLosses >= DEFAULTS.DERIV_MAX_CONSEC_LOSSES) return;
  if (deriv.priceHistory.length < 4) {
    deriv.lastSignal = `Building history: ${deriv.priceHistory.length}/4 ticks - waiting`;
    return;
  }
  const h = deriv.priceHistory.slice(-4);
  const m1 = h[1] - h[0];
  const m2 = h[2] - h[1];
  const m3 = h[3] - h[2];
  // FIX: Tolerant streak - allows 1 flat tick (0 move) so duplicates don't kill signal
  const upCount = [m1, m2, m3].filter((m) => m > 0).length;
  const downCount = [m1, m2, m3].filter((m) => m < 0).length;
  const flatCount = [m1, m2, m3].filter((m) => m === 0).length;
  const allUp = upCount === 3 || (upCount === 2 && flatCount === 1);
  const allDown = downCount === 3 || (downCount === 2 && flatCount === 1);
  if (!allUp && !allDown) {
    deriv.lastSignal = `Mixed ticks ${h.map((p) => p.toFixed(2)).join(' -> ')} - WAIT`;
    return;
  }
  const totalMove = Math.abs(h[3] - h[0]);
  if (totalMove < DEFAULTS.DERIV_MIN_MOVE) {
    deriv.lastSignal = `Streak ${allUp ? 'UP' : 'DOWN'} x3 but move ${totalMove.toFixed(2)} < ${DEFAULTS.DERIV_MIN_MOVE} - WAIT (flat)`;
    return;
  }
  // REVERSAL LOGIC: 3 UP -> PUT (BUY DOWN), 3 DOWN -> CALL (BUY UP)
  if (allUp) {
    deriv.lastSignal = `REVERSAL STREAK UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY DOWN (PUT) 3 ticks`;
    await derivPlaceTrade('PUT', price);
  } else if (allDown) {
    deriv.lastSignal = `REVERSAL STREAK DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY UP (CALL) 3 ticks`;
    await derivPlaceTrade('CALL', price);
  }
}

// ==========================================
// 7. MAIN SOL ENGINE - UNCHANGED
// ==========================================
async function runTradingCycle() {
  if (!state.isRunning) return;
  try {
    const { dateStr } = getLagosTimeInfo();
    if (state.currentDate !== dateStr) await resetDailyStats(dateStr);
    const livePrice = await fetchLivePrice();
    state.lastPrice = livePrice;
    state.priceHistory.push(livePrice);
    if (state.priceHistory.length > DEFAULTS.PRICE_WINDOW_SIZE) state.priceHistory.shift();
    if (state.inPosition && state.entryPrice) {
      if (state.highestPriceSinceEntry === null || livePrice > state.highestPriceSinceEntry) {
        state.highestPriceSinceEntry = livePrice;
      }
      if (!state.hardSell1Price) state.hardSell1Price = Number((state.entryPrice * (1 + DEFAULTS.HARD_SELL_1_PERCENT)).toFixed(4));
      if (!state.hardSell2Price) state.hardSell2Price = Number((state.entryPrice * (1 + DEFAULTS.HARD_SELL_2_PERCENT)).toFixed(4));
      state.takeProfitPrice = state.hardSell2Price;
      if (livePrice >= state.hardSell1Price) {
        await executeMarketSell(livePrice, 'HARD_SELL_1 (+0.8%)');
      } else if (livePrice >= state.hardSell2Price) {
        await executeMarketSell(livePrice, 'HARD_SELL_2 (+2.2%)');
      } else {
        const hs = getHardSellInfo();
        addLog(`Holding SOL | Now: $${livePrice.toFixed(4)} | Entry: $${state.entryPrice.toFixed(4)} | Peak: $${state.highestPriceSinceEntry.toFixed(4)} | HARD SELL 1 $${state.hardSell1Price} (+0.8%, +$${hs.hardSell1ProfitNet} net if sold there) - Need +$${Math.max(0, state.hardSell1Price - livePrice).toFixed(4)} more | HARD SELL 2 $${state.hardSell2Price} (+2.2%) | NO SL | NO TRAIL`);
      }
      await saveStateToDb();
      return;
    }
    if (state.consecutiveLosses >= DEFAULTS.MAX_CONSECUTIVE_LOSSES) return;
    if (state.dailyPnlUsdt <= -Math.abs(Number(state.maxDailyLossUsdt))) return;
    if (state.cooldownUntil && Date.now() < state.cooldownUntil) {
      if (!state.referencePrice) {
        state.referencePrice = livePrice;
        state.buyTargetPrice = Number((livePrice * (1 - DEFAULTS.DIP_BUY_PERCENT)).toFixed(4));
      }
      const minsLeft = Math.max(0, Math.ceil((state.cooldownUntil - Date.now()) / 60000));
      addLog(`COOLDOWN WATCHING 15m FIXED | Price $${livePrice.toFixed(4)} | Last Sell $${state.referencePrice.toFixed(4)} | Next DIP BUY $${state.buyTargetPrice} (-0.5%) | ${minsLeft}m left - watching, not buying`);
      await saveStateToDb();
      return;
    }
    if (!state.referencePrice) {
      state.cooldownUntil = null;
      await setReferencePrice(livePrice);
      return;
    }
    await updateTrailingReference(livePrice);
    const floorGuard = getFloorGuard(livePrice);
    if (floorGuard.blocked) {
      addLog(`FLOOR GUARD BLOCKED | SOL $${livePrice.toFixed(4)} <= $${DEFAULTS.MIN_PRICE_FLOOR.toFixed(2)} Floor - DO NOT BUY`);
      await saveStateToDb();
      return;
    }
    const ceilingGuard = getCeilingGuard(livePrice);
    if (ceilingGuard.blocked) {
      addLog(`CEILING GUARD BLOCKED | SOL $${livePrice.toFixed(4)} > $${DEFAULTS.MAX_AUTO_BUY_PRICE.toFixed(2)} Ceiling - AUTO BUY BLOCKED, use MANUAL BUY`);
      await saveStateToDb();
      return;
    }
    const dropGuard = getDropGuard(livePrice);
    if (dropGuard.blocked) {
      addLog(`DROP GUARD BLOCKED | Price dropped ${dropGuard.dropPct}% in 10m | 10m ago $${dropGuard.price10mAgo.toFixed(4)} -> Now $${dropGuard.priceNow.toFixed(4)} | More than -1.5% - DO NOT BUY even if DIP -0.5% hit`);
      await saveStateToDb();
      return;
    }
    if (!state.buyTargetPrice) {
      state.buyTargetPrice = Number((state.referencePrice * (1 - DEFAULTS.DIP_BUY_PERCENT)).toFixed(4));
    }
    const dipPct = Number((((livePrice - state.referencePrice) / state.referencePrice) * 100).toFixed(3));
    if (livePrice <= state.buyTargetPrice) {
      addLog(`DIP BUY TRIGGERED | Last Sell: $${state.referencePrice.toFixed(4)} | Now: $${livePrice.toFixed(4)} (${dipPct}%) | Target was <= $${state.buyTargetPrice} (-0.5%) | Drop Guard OK - Buying...`);
      await executeMarketBuy(livePrice, 'AUTO');
    } else {
      addLog(`WAITING FOR DIP | Last Sell: $${state.referencePrice.toFixed(4)} | Now: $${livePrice.toFixed(4)} (${dipPct}%) | Need <= $${state.buyTargetPrice} (-0.5%) - Need $${Number((state.buyTargetPrice - livePrice).toFixed(4))} more to drop`);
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
    service: 'SOL + Deriv R_100 Bot - V14.6 STREAK 3 REVERSAL + 3 TICKS + DAILY +$1 / -$1.80 + WEEKLY REPORT',
    network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
    derivMode: DERIV_MODE,
    derivSymbol: DEFAULTS.DERIV_SYMBOL,
    derivTransport: 'Price: Public WS R_100 only + Ping 30s | Trade: REST bulk-purchase contract_parameters | Results: Contract profit first, balance-diff backup',
    status: state.isRunning ? 'RUNNING' : 'PAUSED',
    dateWAT: state.currentDate,
    lastPrice: state.lastPrice,
    inPosition: state.inPosition,
    referencePrice: state.referencePrice,
    buyTargetPrice: state.buyTargetPrice,
    deriv: deriv,
  });
});

app.get('/api/admin/dashboard', requireAdminAuth, async (req, res) => {
  try {
    const trades = await getRecentTradesFromDb(50);
    const derivTrades = await getRecentDerivTrades(50);
    const dailyReport = state.currentDate ? await getDailyReport(state.currentDate) : null;
    const derivDailyReport = deriv.currentDate ? await getDerivDailyReport(deriv.currentDate) : null;
    const weeklyReport = await getWeeklyReport();
    const derivWeeklyReport = await getDerivWeeklyReport();
    const combinedWeeklyReport = await getCombinedWeeklyReport();
    const liveProfit = calcLiveProfit();
    const accountBalance = await getRealAccountBalance();
    const trailing = getHardSellInfo();
    const dropGuard = getDropGuard(state.lastPrice || 0);
    const floorGuard = getFloorGuard(state.lastPrice || 0);
    const ceilingGuard = getCeilingGuard(state.lastPrice || 0);
    res.json({
      network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
      status: state.isRunning ? 'RUNNING' : 'PAUSED',
      config: {
        symbol: DEFAULTS.SYMBOL,
        tradeAmountUsdt: state.tradeAmountUsdt,
        maxDailyLossUsdt: state.maxDailyLossUsdt,
        requireBounceTick: state.requireBounceTick,
        dipBuyPercent: DEFAULTS.DIP_BUY_PERCENT,
        takeProfitPercent: DEFAULTS.TAKE_PROFIT_PERCENT,
        hardSell1Percent: DEFAULTS.HARD_SELL_1_PERCENT,
        hardSell2Percent: DEFAULTS.HARD_SELL_2_PERCENT,
        stopLossPercent: null,
        trailStartPercent: null,
        trailPullbackPercent: null,
        cooldownMinutes: DEFAULTS.COOLDOWN_MINUTES,
        maxTradesPerDay: 'UNLIMITED - 24/7 (but 15m cooldown after every sell)',
        maxConsecutiveLosses: DEFAULTS.MAX_CONSECUTIVE_LOSSES,
        activeHoursWAT: '24/7 - No Restriction',
        adaptiveMode: 'DIP_0.5',
        adaptiveLabel: getAdaptiveLabel(),
        lastTradeOutcome: state.lastTradeOutcome,
        trendWindow10m: DEFAULTS.PRICE_WINDOW_10M,
        trendMinEdgePercent: DEFAULTS.TREND_MIN_EDGE_PERCENT,
        trendMaxExtendPercent: DEFAULTS.TREND_MAX_EXTEND_PERCENT,
        trendMomentumMin: DEFAULTS.TREND_MOMENTUM_MIN,
        dropGuardPercent: DEFAULTS.DROP_GUARD_PERCENT,
        dropGuardThreshold: '-1.5% in 10m',
        minPriceFloor: DEFAULTS.MIN_PRICE_FLOOR,
        floorGuard: 'DO NOT BUY if SOL <= $56.00 - AUTO + MANUAL',
        maxAutoBuyPrice: DEFAULTS.MAX_AUTO_BUY_PRICE,
        ceilingGuard: 'DO NOT AUTO-BUY if SOL > $71.00 - MANUAL BUY BYPASSES',
        derivDailyProfit: DEFAULTS.DERIV_DAILY_PROFIT,
        derivDailyLoss: DEFAULTS.DERIV_DAILY_LOSS,
      },
      market: {
        dateWAT: state.currentDate, lastPrice: state.lastPrice,
        rollingAvg: getRollingAverage(state.priceHistory),
        rollingAvg10m: getRollingAverage(state.priceHistory.slice(-DEFAULTS.PRICE_WINDOW_10M)),
        referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice,
        cooldownUntil: state.cooldownUntil,
        dropGuard, floorGuard, ceilingGuard,
        price10mAgo: dropGuard.price10mAgo,
        dropPct10m: dropGuard.dropPct,
      },
      position: {
        inPosition: state.inPosition, entryPrice: state.entryPrice,
        highestPriceSinceEntry: state.highestPriceSinceEntry, trailingActive: false,
        takeProfitPrice: state.takeProfitPrice, stopLossPrice: null,
        hardSell1Price: state.hardSell1Price, hardSell2Price: state.hardSell2Price,
        trailStartPrice: null, trailingStopPrice: null,
        purchasedQty: state.purchasedQty,
        trailing,
      },
      liveProfit, trailing, hardSellInfo: trailing,
      dropGuard, floorGuard, ceilingGuard, accountBalance,
      statsToday: {
        trades: state.tradesToday,
        wins: state.winsToday, losses: state.lossesToday,
        consecutiveLosses: state.consecutiveLosses, dailyPnlUsdt: state.dailyPnlUsdt,
      },
      dailyReport, derivDailyReport, weeklyReport, derivWeeklyReport, combinedWeeklyReport, trades, logs: state.logs,
      deriv: {
        enabled: deriv.enabled, connected: deriv.connected, mode: DERIV_MODE,
        transport: 'Price: Public WS R_100 only + Ping 30s | Trade: REST bulk-purchase | Results: Contract profit first, balance-diff backup',
        pollCount: deriv.pollCount,
        lastPollAt: deriv.lastPollAt,
        lastPollError: deriv.lastPollError,
        symbol: DEFAULTS.DERIV_SYMBOL, loginid: deriv.loginid, balance: deriv.balance, currency: deriv.currency,
        lastPrice: deriv.lastPrice, ema20: null, referencePrice: deriv.referencePrice, inTrade: deriv.inTrade,
        currentType: deriv.currentType, currentContractId: deriv.currentContractId,
        stake: DEFAULTS.DERIV_STAKE, duration: '3 ticks', signal: deriv.lastSignal, lastResult: deriv.lastResult,
        strategy: 'STREAK 3 REVERSAL + MOVE >= 0.5 - NO EMA',
        streak: DEFAULTS.DERIV_STREAK, emaPeriod: null, minMove: DEFAULTS.DERIV_MIN_MOVE,
        tradesToday: deriv.tradesToday, winsToday: deriv.winsToday, lossesToday: deriv.lossesToday,
        consecutiveLosses: deriv.consecutiveLosses, dailyPnl: deriv.dailyPnl, cooldownUntil: deriv.cooldownUntil,
        dailyProfitTarget: DEFAULTS.DERIV_DAILY_PROFIT, dailyLossLimit: DEFAULTS.DERIV_DAILY_LOSS,
        dailyStoppedReason: deriv.dailyStoppedReason,
        isRunning: deriv.isRunning, trades: derivTrades,
        dailyReport: derivDailyReport, weeklyReport: derivWeeklyReport,
      },
    });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/report/daily', requireAdminAuth, async (req, res) => {
  try {
    const date = req.query.date || state.currentDate || getLagosTimeInfo().dateStr;
    const report = await getDailyReport(date);
    const derivReport = await getDerivDailyReport(date);
    res.json({ sol: report, deriv: derivReport, combinedPnl: Number((report.totalPnlUsdt + derivReport.totalPnl).toFixed(4)) });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/report/weekly', requireAdminAuth, async (req, res) => {
  try {
    const report = await getCombinedWeeklyReport();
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
  state.isRunning = false;
  deriv.isRunning = false;
  addLog('BOT PAUSED via admin (SOL + Deriv).');
  await saveStateToDb();
  await saveDerivToDb();
  res.json({ message: 'Bot paused (SOL + Deriv)', status: 'PAUSED' });
});

app.post('/api/admin/resume', requireAdminAuth, async (req, res) => {
  state.isRunning = true;
  deriv.isRunning = true;
  addLog('BOT RESUMED via admin (SOL + Deriv).');
  await saveStateToDb();
  await saveDerivToDb();
  res.json({ message: 'Bot resumed (SOL + Deriv)', status: 'RUNNING' });
});

app.post('/api/admin/deriv/pause', requireAdminAuth, async (req, res) => {
  deriv.isRunning = false;
  addLog('DERIV PAUSED via admin (SOL keeps running).');
  await saveDerivToDb();
  res.json({ message: 'Deriv paused', status: 'PAUSED' });
});

app.post('/api/admin/deriv/resume', requireAdminAuth, async (req, res) => {
  deriv.isRunning = true;
  deriv.dailyStoppedReason = null;
  addLog('DERIV RESUMED via admin (SOL keeps running). Daily stop cleared.');
  await saveDerivToDb();
  res.json({ message: 'Deriv resumed', status: 'RUNNING' });
});

app.post('/api/admin/deriv/reset-daily', requireAdminAuth, async (req, res) => {
  deriv.dailyStoppedReason = null;
  deriv.dailyPnl = 0;
  deriv.tradesToday = 0;
  deriv.winsToday = 0;
  deriv.lossesToday = 0;
  deriv.consecutiveLosses = 0;
  deriv.cooldownUntil = null;
  addDerivLog('Deriv daily manually reset via admin.');
  await saveDerivToDb();
  res.json({ message: 'Deriv daily reset', dailyPnl: deriv.dailyPnl });
});

app.post('/api/admin/buy', requireAdminAuth, async (req, res) => {
  try {
    if (!state.isRunning) return res.status(400).json({ error: 'Bot is paused. Resume first.' });
    if (state.inPosition) return res.status(400).json({ error: 'Already in position. Sell first.' });
    const livePrice = await fetchLivePrice();
    state.lastPrice = livePrice;
    const floorGuard = getFloorGuard(livePrice);
    if (floorGuard.blocked) return res.status(400).json({ error: floorGuard.reason });
    await executeMarketBuy(livePrice, 'MANUAL');
    res.json({ message: 'Manual buy executed', entryPrice: state.entryPrice, qty: state.purchasedQty });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/sell', requireAdminAuth, async (req, res) => {
  try {
    if (!state.inPosition) return res.status(400).json({ error: 'No position to sell.' });
    const livePrice = await fetchLivePrice();
    state.lastPrice = livePrice;
    await executeMarketSell(livePrice, 'MANUAL_SELL');
    res.json({ message: 'Manual sell executed', lastPrice: livePrice });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/logs', requireAdminAuth, async (req, res) => {
  try {
    const r = await db.query('SELECT id, message, created_at AS "createdAt" FROM bot_logs ORDER BY id DESC LIMIT 100;');
    res.json(r.rows);
  } catch (err) { res.status(500).json({ error: err.message }); }
});

// ==========================================
// 9. START SERVER
// ==========================================
const PORT = process.env.PORT || 3000;

async function start() {
  try {
    await initDatabase();
    await syncBinanceTime();
    connectDerivPublic();
    setInterval(async () => {
      try { await derivFetchBalance(); } catch {}
    }, 60000);
    setInterval(runTradingCycle, DEFAULTS.POLL_INTERVAL_MS);
    runTradingCycle();
    app.listen(PORT, '0.0.0.0', () => {
      addLog(`Bot server started on port ${PORT} | SOL V11 + Deriv R_100 V14.6 | Deriv Daily +$${DEFAULTS.DERIV_DAILY_PROFIT} / -$${DEFAULTS.DERIV_DAILY_LOSS} | Weekly Report ON`);
    });
  } catch (err) {
    console.error('Startup failed:', err);
    process.exit(1);
  }
}

start();