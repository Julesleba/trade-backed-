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
// 1. STRATEGY DEFAULTS - V13 - NO WEBSOCKET
// SOL V11 UNCHANGED
// SOL: DIP -0.5% + DROP -1.5% + FLOOR $56 + CEILING $71 + SELL +0.8% + NO SL + NO TRAIL + POLL 30s
// DERIV: R_100 Up/Down 5 ticks + DIP -0.5% / +0.5% + STAKE $0.35 FIXED + 1 AT A TIME + POLL 2s REST
// NO WS - ONLY fetch() - NO 520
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
  DERIV_DIP_PERCENT: 0.005,
  DERIV_DURATION: 5,
  DERIV_DURATION_UNIT: 't',
  DERIV_MAX_CONSEC_LOSSES: 3,
  DERIV_DAILY_LOSS: 3.50,
  DERIV_COOLDOWN_MINUTES: 15,
  DERIV_POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};

const DERIV_TOKEN = process.env.DERIV_TOKEN || '';
const DERIV_MODE = (process.env.DERIV_MODE || 'demo').toLowerCase();
const DERIV_APP_ID = process.env.DERIV_APP_ID || '';
const DERIV_REST_BASE = (process.env.DERIV_REST_BASE || 'https://api.derivws.com').replace(/\/+$/, '');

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
  connected: true,
  loginid: null,
  balance: 0,
  currency: 'USD',
  lastPrice: null,
  priceHistory: [],
  referencePrice: null,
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
      inTrade: false,
      currentContractId: null,
      connected: true,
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
    await db.query(
      `INSERT INTO deriv_trades
        (trade_number, trade_date, symbol, type, stake, entry_price, exit_price, pnl, outcome, contract_id, closed_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11);`,
      [record.tradeNumber, record.date, record.symbol, record.type, record.stake, record.entryPrice, record.exitPrice, record.pnl, record.outcome, record.contractId, record.closedAt]
    );
  } catch (err) {
    console.error('Failed inserting Deriv trade:', err.message);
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
  addLog(`[DERIV R_100 REST] ${message}`);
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
      addLog(`DAILY REPORT ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnlUsdt} | ${y.verdict}`);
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
  deriv.currentDate = newDateStr;
  deriv.tradesToday = 0;
  deriv.winsToday = 0;
  deriv.lossesToday = 0;
  deriv.consecutiveLosses = 0;
  deriv.dailyPnl = 0;
  deriv.cooldownUntil = null;
  deriv.referencePrice = null;
  addDerivLog(`New day (${newDateStr}). Deriv reset. Stake: $${DEFAULTS.DERIV_STAKE} Daily Loss Limit: -$${DEFAULTS.DERIV_DAILY_LOSS}`);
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
// 6b. DERIV ENGINE - V13 - REST ONLY - NO WEBSOCKET
// Poll price every 2s via HTTPS fetch()
// Trade via REST bulk-purchase with PAT token
// No ws import, no connectDeriv, no 520
// ==========================================
function derivRestHeaders() {
  const h = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${DERIV_TOKEN}`,
  };
  if (DERIV_APP_ID) h['Deriv-App-ID'] = DERIV_APP_ID;
  return h;
}

function extractDerivPrice(data) {
  if (!data || typeof data !== 'object') return null;
  const candidates = [
    data.price,
    data.quote,
    data.tick?.quote,
    data.ticks?.[0]?.quote,
    data.ticks?.[0]?.price,
    data.data?.price,
    data.data?.quote,
    data.result?.price,
    data.result?.quote,
    data.ticks_history?.prices?.at?.(-1),
    data.history?.prices?.at?.(-1),
    data.prices?.at?.(-1),
  ];
  for (const c of candidates) {
    const n = Number(c);
    if (Number.isFinite(n) && n > 0) return n;
  }
  if (Array.isArray(data)) {
    for (const item of data) {
      const n = Number(item?.quote ?? item?.price ?? item?.close);
      if (Number.isFinite(n) && n > 0) return n;
    }
  }
  return null;
}

async function derivFetchPrice() {
  // Try Deriv REST market-data endpoints in order. First one that returns a price wins.
  const urls = [
    `${DERIV_REST_BASE}/trading/v1/options/market-data/ticks?symbol=${DEFAULTS.DERIV_SYMBOL}`,
    `${DERIV_REST_BASE}/trading/v1/options/market-data/quotes?symbols=${DEFAULTS.DERIV_SYMBOL}`,
    `${DERIV_REST_BASE}/trading/v1/options/ticks?symbol=${DEFAULTS.DERIV_SYMBOL}`,
  ];
  let lastError = null;
  for (const url of urls) {
    try {
      const res = await fetch(url, { headers: derivRestHeaders(), signal: AbortSignal.timeout(5000) });
      const text = await res.text();
      let data = {};
      try { data = JSON.parse(text); } catch { data = {}; }
      if (!res.ok) {
        lastError = `HTTP ${res.status} ${String(text).slice(0, 120)}`;
        continue;
      }
      const price = extractDerivPrice(data);
      if (price) return price;
      lastError = `No price in response from ${url}`;
    } catch (e) {
      lastError = e.message;
    }
  }
  throw new Error(lastError || 'No Deriv price');
}

async function derivFetchBalance() {
  try {
    const res = await fetch(`${DERIV_REST_BASE}/trading/v1/options/accounts`, {
      headers: derivRestHeaders(),
      signal: AbortSignal.timeout(8000),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) return;
    const list = data.accounts || data.data || data.result || [];
    const arr = Array.isArray(list) ? list : [];
    if (arr.length) {
      const demo = arr.find((a) => String(a.type || a.account_type || '').toLowerCase().includes('demo'));
      const picked = DERIV_MODE === 'demo' ? (demo || arr[0]) : (arr.find((a) => String(a.type || a.account_type || '').toLowerCase().includes('real')) || arr[0]);
      if (picked) {
        if (picked.balance != null) deriv.balance = Number(picked.balance);
        if (picked.currency) deriv.currency = picked.currency;
        if (picked.loginid || picked.account_id) deriv.loginid = picked.loginid || picked.account_id;
      }
    }
  } catch {}
}

async function derivRestBuy(contractType, tickPrice) {
  // POST bulk-purchase - pure HTTPS, no WS
  const modePath = DERIV_MODE === 'live' ? 'real' : 'demo';
  const url = `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-purchase/${modePath}`;
  const body = {
    contracts: [
      {
        underlying_symbol: DEFAULTS.DERIV_SYMBOL,
        symbol: DEFAULTS.DERIV_SYMBOL,
        contract_type: contractType,
        amount: DEFAULTS.DERIV_STAKE,
        stake: DEFAULTS.DERIV_STAKE,
        currency: deriv.currency || 'USD',
        duration: DEFAULTS.DERIV_DURATION,
        duration_unit: DEFAULTS.DERIV_DURATION_UNIT,
      },
    ],
  };
  const res = await fetch(url, {
    method: 'POST',
    headers: derivRestHeaders(),
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  let data = {};
  try { data = JSON.parse(text); } catch { data = {}; }
  if (!res.ok) {
    const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 200);
    throw new Error(`Bulk-purchase HTTP ${res.status}: ${msg}`);
  }
  return data;
}

function extractContractResult(data) {
  const list = data.contracts || data.results || data.data || [];
  const c = Array.isArray(list) ? list[0] : list;
  if (!c || typeof c !== 'object') return null;
  const id = c.contract_id || c.id || c.contractId || String(Date.now());
  const pnl = Number(c.profit ?? c.pnl ?? c.net_profit ?? 0);
  const buyPrice = Number(c.buy_price ?? c.stake ?? c.amount ?? DEFAULTS.DERIV_STAKE);
  const sellPrice = Number(c.sell_price ?? c.payout ?? c.exit_price ?? buyPrice + pnl);
  return { id, pnl, buyPrice, sellPrice, raw: c };
}

async function derivSettleTrade(contractType, tickPrice, buyData) {
  // Bulk-purchase returns settled or pending. If pending, wait 12s (5 ticks ~10s) then treat as settled via price check.
  // We poll price once more after 12s to set new reference, and use profit from response if present.
  const first = extractContractResult(buyData);
  let pnl = first ? first.pnl : 0;
  let contractId = first ? first.id : String(Date.now());
  let entry = first ? first.buyPrice : DEFAULTS.DERIV_STAKE;
  let exit = first ? first.sellPrice : entry;

  // If API did not return profit yet (pending), wait for 5 ticks to finish
  const hasProfit = buyData && JSON.stringify(buyData).includes('profit');
  if (!hasProfit) {
    await new Promise((r) => setTimeout(r, 12000));
    try {
      const after = await derivFetchPrice();
      if (Number.isFinite(after) && after > 0) {
        // New reference = price after trade
        deriv.referencePrice = after;
      }
    } catch {}
    // Without a profit field we cannot know WIN/LOSS from REST alone.
    // Log as UNKNOWN and do NOT fake a PnL. Balance will be corrected on next balance fetch.
    addDerivLog(`Trade ${contractId} finished (no profit field in REST response). Check Deriv app for result. Reference updated. NOT counting fake PnL.`);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    deriv.currentType = null;
    await saveDerivToDb();
    return;
  }

  const win = pnl > 0;
  const { dateStr } = getLagosTimeInfo();
  deriv.tradesToday += 1;
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4));
  if (win) {
    deriv.winsToday += 1;
    deriv.consecutiveLosses = 0;
  } else {
    deriv.lossesToday += 1;
    deriv.consecutiveLosses += 1;
  }
  deriv.lastResult = { type: contractType, pnl, outcome: win ? 'WIN' : 'LOSS', entry, exit, at: new Date().toISOString() };
  await insertDerivTrade({
    tradeNumber: deriv.tradesToday,
    date: deriv.currentDate || dateStr,
    symbol: DEFAULTS.DERIV_SYMBOL,
    type: contractType,
    stake: DEFAULTS.DERIV_STAKE,
    entryPrice: entry,
    exitPrice: exit,
    pnl,
    outcome: win ? 'WIN' : 'LOSS',
    contractId: String(contractId),
    closedAt: new Date().toISOString(),
  });
  addDerivLog(`${win ? 'WIN' : 'LOSS'} ${contractType} | PnL $${pnl} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl}`);
  if (deriv.consecutiveLosses >= DEFAULTS.DERIV_MAX_CONSEC_LOSSES) {
    deriv.cooldownUntil = Date.now() + DEFAULTS.DERIV_COOLDOWN_MINUTES * 60 * 1000;
    addDerivLog(`3 losses in a row - Deriv PAUSED 15m`);
  }
  if (deriv.dailyPnl <= -Math.abs(DEFAULTS.DERIV_DAILY_LOSS)) {
    addDerivLog(`Daily loss -$${DEFAULTS.DERIV_DAILY_LOSS} hit - Deriv STOPPED for today`);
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
    addDerivLog(`${contractType === 'CALL' ? 'BUY UP (CALL)' : 'BUY DOWN (PUT)'} | Stake $${DEFAULTS.DERIV_STAKE} | R_100 @ ${tickPrice} | Ref $${deriv.referencePrice} | 5 ticks | REST bulk-purchase`);
    const data = await derivRestBuy(contractType, tickPrice);
    const c = extractContractResult(data);
    deriv.currentContractId = c ? c.id : String(Date.now());
    addDerivLog(`Bought ${contractType} Contract ${deriv.currentContractId} | Waiting settle...`);
    await derivSettleTrade(contractType, tickPrice, data);
  } catch (e) {
    addDerivLog(`Trade fail: ${e.message}`);
    deriv.inTrade = false;
    deriv.currentContractId = null;
    await saveDerivToDb();
  }
}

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
  if (deriv.cooldownUntil && Date.now() < deriv.cooldownUntil) return;
  if (deriv.dailyPnl <= -Math.abs(DEFAULTS.DERIV_DAILY_LOSS)) return;
  if (deriv.consecutiveLosses >= DEFAULTS.DERIV_MAX_CONSEC_LOSSES) return;
  if (!deriv.referencePrice) {
    deriv.referencePrice = price;
    deriv.lastSignal = `Ref set $${price} (REST 2s poll)`;
    await saveDerivToDb();
    return;
  }
  const ref = deriv.referencePrice;
  const dipTarget = ref * (1 - DEFAULTS.DERIV_DIP_PERCENT);
  const riseTarget = ref * (1 + DEFAULTS.DERIV_DIP_PERCENT);
  if (price <= dipTarget) {
    deriv.lastSignal = `DIP -0.5% Ref $${ref} Now $${price} -> BUY UP`;
    await derivPlaceTrade('CALL', price);
  } else if (price >= riseTarget) {
    deriv.lastSignal = `RISE +0.5% Ref $${ref} Now $${price} -> BUY DOWN`;
    await derivPlaceTrade('PUT', price);
  }
}

let derivPollRunning = false;
async function runDerivPoll() {
  if (!DERIV_TOKEN) return;
  if (derivPollRunning) return;
  derivPollRunning = true;
  try {
    deriv.pollCount += 1;
    deriv.lastPollAt = Date.now();
    const price = await derivFetchPrice();
    deriv.lastPollError = null;
    // Update reference after a settled trade if needed
    if (deriv.referencePrice && deriv.lastResult && !deriv.inTrade) {
      // Keep last reference until next signal - do not overwrite
    }
    await onDerivPrice(price);
    if (deriv.pollCount % 30 === 0) {
      await derivFetchBalance();
      await saveDerivToDb();
    }
  } catch (e) {
    deriv.lastPollError = e.message;
    // Log only every 15th failure to avoid log spam - 2s poll = 30s between logs
    if (deriv.pollCount % 15 === 0) {
      addDerivLog(`Poll fail (${deriv.pollCount}): ${e.message.slice(0, 200)} - Check DERIV_APP_ID + PAT scope + REST endpoint`);
    }
  } finally {
    derivPollRunning = false;
  }
}

// ==========================================
// 7. MAIN SOL ENGINE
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
    service: 'SOL + Deriv R_100 Bot - V13 REST NO WS',
    network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE',
    derivMode: DERIV_MODE,
    derivSymbol: DEFAULTS.DERIV_SYMBOL,
    derivPollMs: DEFAULTS.DERIV_POLL_MS,
    derivTransport: 'REST fetch() only - no WebSocket',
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
    const weeklyReport = await getWeeklyReport();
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
      dailyReport, weeklyReport, trades, logs: state.logs,
      deriv: {
        enabled: deriv.enabled, connected: deriv.connected, mode: DERIV_MODE,
        transport: 'REST fetch() only - no WebSocket',
        pollMs: DEFAULTS.DERIV_POLL_MS,
        pollCount: deriv.pollCount,
        lastPollAt: deriv.lastPollAt,
        lastPollError: deriv.lastPollError,
        symbol: DEFAULTS.DERIV_SYMBOL, loginid: deriv.loginid, balance: deriv.balance, currency: deriv.currency,
        lastPrice: deriv.lastPrice, referencePrice: deriv.referencePrice, inTrade: deriv.inTrade,
        currentType: deriv.currentType, currentContractId: deriv.currentContractId,
        stake: DEFAULTS.DERIV_STAKE, duration: '5 ticks', signal: deriv.lastSignal, lastResult: deriv.lastResult,
        tradesToday: deriv.tradesToday, winsToday: deriv.winsToday, lossesToday: deriv.lossesToday,
        consecutiveLosses: deriv.consecutiveLosses, dailyPnl: deriv.dailyPnl, cooldownUntil: deriv.cooldownUntil,
        isRunning: deriv.isRunning, trades: derivTrades,
      },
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
  state.isRunning = false;
  deriv.isRunning = false;
  addLog('Bot PAUSED via Admin Dashboard. (SOL + Deriv)');
  await saveStateToDb();
  await saveDerivToDb();
  res.json({ message: 'Bot paused', isRunning: state.isRunning });
});

app.post('/api/admin/resume', requireAdminAuth, async (req, res) => {
  state.isRunning = true;
  deriv.isRunning = true;
  deriv.cooldownUntil = null;
  addLog('Bot RESUMED via Admin Dashboard. (SOL + Deriv)');
  await saveStateToDb();
  await saveDerivToDb();
  res.json({ message: 'Bot resumed', isRunning: state.isRunning });
});

app.post('/api/admin/reset-anchor', requireAdminAuth, async (req, res) => {
  try {
    if (state.inPosition) return res.status(400).json({ error: 'Cannot reset anchor while holding an open position.' });
    const price = await fetchLivePrice(); state.lastPrice = price; await setReferencePrice(price);
    res.json({ message: 'Reference price reset', referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/manual-buy', requireAdminAuth, async (req, res) => {
  try {
    if (state.inPosition) return res.status(400).json({ error: 'Already in position - sell first or Panic Sell first.' });
    const price = await fetchLivePrice();
    state.lastPrice = price;
    const floorGuard = getFloorGuard(price);
    if (floorGuard.blocked) {
      addLog(`MANUAL BUY BLOCKED by FLOOR | SOL $${price.toFixed(4)} <= $56.00 Floor - Manual Buy also blocked`);
      await saveStateToDb();
      return res.status(400).json({ error: `Manual Buy blocked: SOL $${price.toFixed(4)} <= $56.00 Floor. Floor applies to Manual Buy too.` });
    }
    if (state.dailyPnlUsdt <= -Math.abs(Number(state.maxDailyLossUsdt))) {
      return res.status(400).json({ error: 'Daily loss limit hit - Manual Buy blocked for today.' });
    }
    await executeMarketBuy(price, 'MANUAL');
    res.json({ message: 'Manual Buy executed', entryPrice: state.entryPrice, hardSell1Price: state.hardSell1Price, hardSell2Price: state.hardSell2Price, qty: state.purchasedQty });
  } catch (err) {
    addLog(`MANUAL BUY ERROR: ${err.message}`);
    await saveStateToDb();
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/admin/panic-sell', requireAdminAuth, async (req, res) => {
  try {
    if (!state.inPosition) return res.status(400).json({ error: 'No open position to close.' });
    const price = await fetchLivePrice(); state.lastPrice = price; await executeMarketSell(price, 'MANUAL_PANIC_SELL');
    res.json({ message: 'Emergency sell executed', exitPrice: price });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/force-clear', requireAdminAuth, async (req, res) => {
  try {
    if (!state.inPosition) return res.status(400).json({ error: 'No open position to clear.' });
    const price = await fetchLivePrice();
    addLog(`FORCE CLEAR pressed - Clearing stuck position at ~$${price.toFixed(4)} without Binance order (dust / NOTIONAL fix)`);
    await clearStuckPosition(price, 'MANUAL_FORCE_CLEAR');
    res.json({ message: 'Stuck position force-cleared. Bot is now FREE.', referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.post('/api/admin/deriv/pause', requireAdminAuth, async (req, res) => {
  deriv.isRunning = false;
  addDerivLog('Deriv PAUSED');
  await saveDerivToDb();
  res.json({ message: 'Deriv paused' });
});

app.post('/api/admin/deriv/resume', requireAdminAuth, async (req, res) => {
  deriv.isRunning = true;
  deriv.cooldownUntil = null;
  addDerivLog('Deriv RESUMED');
  await saveDerivToDb();
  res.json({ message: 'Deriv resumed' });
});

app.post('/api/admin/deriv/reset-ref', requireAdminAuth, async (req, res) => {
  if (deriv.inTrade) return res.status(400).json({ error: 'In Deriv trade - wait' });
  deriv.referencePrice = deriv.lastPrice;
  deriv.lastSignal = `Ref reset $${deriv.lastPrice}`;
  await saveDerivToDb();
  res.json({ message: 'Deriv ref reset', referencePrice: deriv.referencePrice });
});

app.post('/api/admin/deriv/test-price', requireAdminAuth, async (req, res) => {
  try {
    const price = await derivFetchPrice();
    res.json({ message: 'Deriv REST price OK', price, symbol: DEFAULTS.DERIV_SYMBOL });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

// ==========================================
// 9. STARTUP - NO WEBSOCKET
// ==========================================
const PORT = process.env.PORT || 3000;
initDatabase()
  .then(() => console.log('Neon DB connected'))
  .catch((err) => console.error('Database initialization failed, continuing with in-memory state:', err.message))
  .finally(() => {
    app.listen(PORT, async () => {
      addLog(`Server started on port ${PORT} (${USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE'}) + DERIV ${DERIV_MODE.toUpperCase()} R_100 REST NO WS - V13: SOL DIP BUY -0.5% (30s) + DERIV Up/Down 5 ticks $0.35 fixed 1-at-a-time (REST poll ${DEFAULTS.DERIV_POLL_MS}ms) | Cooldown 15m | SOL HARD SELL 1 +0.8% | NO SL | NO TRAIL`);
      await syncBinanceTime();
      runTradingCycle();
      setInterval(runTradingCycle, DEFAULTS.POLL_INTERVAL_MS);
      setInterval(syncBinanceTime, 60 * 60 * 1000);
      // Deriv REST poll - 2s, no WS
      if (DERIV_TOKEN) {
        addDerivLog(`REST mode started. Poll every ${DEFAULTS.DERIV_POLL_MS}ms (30/min, limit 60/min). PAT token OK. AppID: ${DERIV_APP_ID || '(missing - set DERIV_APP_ID)'}`);
        runDerivPoll();
        setInterval(runDerivPoll, DEFAULTS.DERIV_POLL_MS);
      } else {
        addDerivLog('No DERIV_TOKEN - Deriv disabled.');
      }
    });
  });