// index.js - V16.0 - SOLFDUSD FAST CYCLE + Server - Deriv imported from deriv.js - MATCHES DERIV V15.0
// SOL CHANGES ONLY: SOLFDUSD, DIP -0.35% trailing reference, SELL +0.35%, LIMIT_MAKER, 1m cooldown, 5s poll, fee 0
// NO SOL DAILY PROFIT/LOSS LIMIT - 24/7 - Records/journal/reports/dashboard fields kept as before
// DERIV UNTOUCHED: all Deriv imports, routes, DB, risk, clear-daily exactly as V15.0
import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import crypto from 'crypto';
import pg from 'pg';
import { deriv, DERIV_DEFAULTS, DERIV_TOKEN, DERIV_MODE, DERIV_APP_ID, DERIV_ACCOUNT_ID, setDerivDeps, setDerivState, connectDerivPublic, resetDerivDaily, clearDerivDailyLimit, setDerivRisk, getDerivRisk } from './deriv.js';

dotenv.config();
const { Pool } = pg;
const app = express();
app.use(express.json());
app.use(cors({ origin: process.env.ALLOWED_ORIGIN || '*', allowedHeaders: ['Content-Type', 'x-admin-secret', 'x-admin-key', 'Authorization'], methods: ['GET', 'POST', 'OPTIONS'] }));

const DEFAULTS = {
  SYMBOL: 'SOLFDUSD', QUOTE_ASSET: 'FDUSD', TRADE_AMOUNT_USDT: 5.5, MIN_TRADE_USDT: 5.10,
  DIP_BUY_PERCENT: 0.0035, HARD_SELL_1_PERCENT: 0.0035, HARD_SELL_2_PERCENT: 0.0035,
  TAKE_PROFIT_PERCENT: 0.0035, REQUIRE_BOUNCE_TICK: false,
  PRICE_WINDOW_SIZE: 120, PRICE_WINDOW_10M: 120,
  TREND_MIN_EDGE_PERCENT: 0.0005, TREND_MAX_EXTEND_PERCENT: 0.008, TREND_MOMENTUM_MIN: 0.0002,
  DROP_GUARD_PERCENT: 0.015, MIN_PRICE_FLOOR: 56.00, MAX_AUTO_BUY_PRICE: 71.00,
  FEE_RATE_PER_SIDE: 0, MAX_CONSECUTIVE_LOSSES: 999999,
  DAILY_LOSS_PERCENT_OF_AMOUNT: 0, MAX_DAILY_LOSS_USDT: 999999,
  COOLDOWN_MINUTES: 1, POLL_INTERVAL_MS: 5 * 1000, TIMEZONE: 'Africa/Lagos',
};

if (!process.env.DATABASE_URL) { console.error('Missing DATABASE_URL'); process.exit(1); }
const db = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
const USE_BINANCE_TESTNET = (process.env.BINANCE_TESTNET ?? process.env.USE_TESTNET ?? 'true') !== 'false';
const BINANCE_BASE_URL = USE_BINANCE_TESTNET ? 'https://testnet.binance.vision/api' : 'https://api.binance.com/api';
const BINANCE_API_KEY = process.env.BINANCE_API_KEY || '';
const BINANCE_API_SECRET = process.env.BINANCE_API_SECRET || '';
let binanceTimeOffset = 0;
let cycleBusy = false;
let lastWaitLogAt = 0;

async function binancePublicRequest(path, params = {}) {
  const qs = new URLSearchParams(params).toString();
  const url = `${BINANCE_BASE_URL}${path}${qs ? `?${qs}` : ''}`;
  const res = await fetch(url);
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.code) throw new Error(data.msg || `Binance public request failed (${res.status})`);
  return data;
}
async function syncBinanceTime() {
  try { const data = await binancePublicRequest('/v3/time'); binanceTimeOffset = data.serverTime - Date.now(); console.log(`Binance time synced, offset: ${binanceTimeOffset}ms`); }
  catch (err) { console.error('Binance time sync failed:', err.message); binanceTimeOffset = 0; }
}
function signBinanceParams(params = {}) {
  if (!BINANCE_API_KEY || !BINANCE_API_SECRET) throw new Error('Missing BINANCE_API_KEY or BINANCE_API_SECRET');
  const query = new URLSearchParams({ ...params, recvWindow: '5000', timestamp: (Date.now() + binanceTimeOffset).toString() }).toString();
  const signature = crypto.createHmac('sha256', BINANCE_API_SECRET).update(query).digest('hex');
  return `${query}&signature=${signature}`;
}
async function binanceSignedRequest(method, path, params = {}) {
  const signedQs = signBinanceParams(params);
  const url = `${BINANCE_BASE_URL}${path}?${signedQs}`;
  const res = await fetch(url, { method, headers: { 'X-MBX-APIKEY': BINANCE_API_KEY } });
  const data = await res.json().catch(() => ({}));
  if (!res.ok || data.code) throw new Error(data.msg || `Binance signed request failed (${res.status})`);
  return data;
}

let state = {
  isRunning: true, tradeAmountUsdt: DEFAULTS.TRADE_AMOUNT_USDT, maxDailyLossUsdt: DEFAULTS.MAX_DAILY_LOSS_USDT,
  requireBounceTick: DEFAULTS.REQUIRE_BOUNCE_TICK, currentDate: '', referencePrice: null, buyTargetPrice: null,
  inPosition: false, entryPrice: null, highestPriceSinceEntry: null, trailingActive: false,
  takeProfitPrice: null, stopLossPrice: null, trailStartPrice: null, trailingStopPrice: null,
  hardSell1Price: null, hardSell2Price: null, purchasedQty: 0, tradesToday: 0, consecutiveLosses: 0,
  winsToday: 0, lossesToday: 0, dailyPnlUsdt: 0, cooldownUntil: null, lastPrice: null,
  priceHistory: [], logs: [], adaptiveMode: 'DIP_0.35_FDUSD', lastTradeOutcome: null,
  pendingBuyOrderId: null, pendingBuyPrice: null, pendingBuyQty: 0,
  pendingSellOrderId: null, pendingSellPrice: null,
};
function calcDailyLossFromAmount(a) { return 999999; }
const r4 = (n) => Number(Number(n).toFixed(4));
const orderPrice = (n) => Number(n).toFixed(2); // SOLFDUSD tick 0.01
const floorQty = (n) => Math.floor(Number(n) * 1000) / 1000;

async function initDatabase() {
  await db.query(`CREATE TABLE IF NOT EXISTS bot_state (id INTEGER PRIMARY KEY, data JSONB NOT NULL, updated_at TIMESTAMPTZ DEFAULT NOW());`);
  await db.query(`CREATE TABLE IF NOT EXISTS trade_journal (id SERIAL PRIMARY KEY, trade_number INTEGER, trade_date TEXT, entry_price DOUBLE PRECISION, exit_price DOUBLE PRECISION, qty DOUBLE PRECISION, pnl_usdt DOUBLE PRECISION, outcome TEXT, reason TEXT, closed_at TIMESTAMPTZ DEFAULT NOW());`);
  await db.query(`CREATE TABLE IF NOT EXISTS bot_logs (id SERIAL PRIMARY KEY, message TEXT, created_at TIMESTAMPTZ DEFAULT NOW());`);
  await db.query(`CREATE TABLE IF NOT EXISTS deriv_state (id INTEGER PRIMARY KEY, data JSONB NOT NULL, updated_at TIMESTAMPTZ DEFAULT NOW());`);
  await db.query(`CREATE TABLE IF NOT EXISTS deriv_trades (id SERIAL PRIMARY KEY, trade_number INTEGER, trade_date TEXT, symbol TEXT, type TEXT, stake DOUBLE PRECISION, entry_price DOUBLE PRECISION, exit_price DOUBLE PRECISION, pnl DOUBLE PRECISION, outcome TEXT, contract_id TEXT, closed_at TIMESTAMPTZ DEFAULT NOW());`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS exit_reason TEXT;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS peak_pnl DOUBLE PRECISION;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS fall_from_peak DOUBLE PRECISION;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS lowest_pnl DOUBLE PRECISION;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS steps TEXT;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS ticks INTEGER;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS time_sec INTEGER;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS high_price DOUBLE PRECISION;`);
  await db.query(`ALTER TABLE deriv_trades ADD COLUMN IF NOT EXISTS low_price DOUBLE PRECISION;`);
  const res = await db.query('SELECT data FROM bot_state WHERE id = 1');
  if (res.rows.length > 0 && res.rows[0].data) {
    const d = res.rows[0].data;
    state = { ...state, ...d, tradeAmountUsdt: Number(d.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT), maxDailyLossUsdt: 999999, logs: Array.isArray(d.logs) ? d.logs.slice(0, 100) : [], priceHistory: Array.isArray(d.priceHistory) ? d.priceHistory.slice(-DEFAULTS.PRICE_WINDOW_SIZE) : [], adaptiveMode: 'DIP_0.35_FDUSD', lastTradeOutcome: d.lastTradeOutcome || null, trailingActive: false, stopLossPrice: null, trailingStopPrice: null, trailStartPrice: null,
      hardSell1Price: d.entryPrice ? r4(d.entryPrice * (1 + DEFAULTS.HARD_SELL_1_PERCENT)) : null,
      hardSell2Price: d.entryPrice ? r4(d.entryPrice * (1 + DEFAULTS.HARD_SELL_2_PERCENT)) : null,
      takeProfitPrice: d.entryPrice ? r4(d.entryPrice * (1 + DEFAULTS.TAKE_PROFIT_PERCENT)) : null };
  } else { await saveStateToDb(); }
  const dr = await db.query('SELECT data FROM deriv_state WHERE id = 1');
  if (dr.rows.length > 0 && dr.rows[0].data) {
    if (dr.rows[0].data.risk) { try { setDerivRisk(dr.rows[0].data.risk); } catch {} }
    setDerivState({ ...dr.rows[0].data, priceHistory: [], ema20: null, inTrade: false, currentContractId: null, connected: false, referencePrice: null, cooldownUntil: null, dailyStoppedReason: dr.rows[0].data.dailyStoppedReason || null, sessionStoppedReason: dr.rows[0].data.sessionStoppedReason || null });
  } else { await saveDerivToDb(); }
}
async function saveStateToDb() { try { await db.query(`INSERT INTO bot_state (id, data, updated_at) VALUES (1, $1::jsonb, NOW()) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW();`, [JSON.stringify(state)]); } catch (e) { console.error('Failed saving state:', e.message); } }
async function saveDerivToDb() { try { const copy = { ...deriv, priceHistory: [], risk: getDerivRisk() }; await db.query(`INSERT INTO deriv_state (id, data, updated_at) VALUES (1, $1::jsonb, NOW()) ON CONFLICT (id) DO UPDATE SET data = EXCLUDED.data, updated_at = NOW();`, [JSON.stringify(copy)]); } catch (e) { console.error('Failed saving Deriv state:', e.message); } }
async function insertTradeToDb(r) { try { await db.query(`INSERT INTO trade_journal (trade_number, trade_date, entry_price, exit_price, qty, pnl_usdt, outcome, reason, closed_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9);`, [r.tradeNumber, r.date, r.entryPrice, r.exitPrice, r.qty, r.pnlUsdt, r.outcome, r.reason, r.closedAt]); } catch (e) { console.error('Failed inserting trade:', e.message); } }
async function insertDerivTrade(r) { try { const x = await db.query(`INSERT INTO deriv_trades (trade_number, trade_date, symbol, type, stake, entry_price, exit_price, pnl, outcome, contract_id, closed_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING id;`, [r.tradeNumber, r.date, r.symbol, r.type, r.stake, r.entryPrice, r.exitPrice, r.pnl, r.outcome, r.contractId, r.closedAt]); return x.rows[0]?.id || null; } catch (e) { console.error('Failed inserting Deriv trade:', e.message); return null; } }
async function updateDerivTradeResult(dbId, pnl, outcome, exitPrice, exitReason = null, movement = null) {
  if (!dbId) return;
  try {
    const m = movement || {};
    const stepsStr = Array.isArray(m.steps) ? m.steps.map(s => Number(s).toFixed(2)).join(',') : (m.steps || null);
    await db.query(`UPDATE deriv_trades SET pnl=$1, outcome=$2, exit_price=$3, exit_reason=$4, peak_pnl=$5, fall_from_peak=$6, steps=$7, ticks=$8, time_sec=$9, high_price=$10, low_price=$11, lowest_pnl=$12 WHERE id=$13;`, [pnl, outcome, exitPrice, exitReason, m.peakPnl ?? null, m.fallFromPeak ?? null, stepsStr, m.ticks ?? null, m.timeSec ?? null, m.high ?? null, m.low ?? null, m.lowestPnl ?? null, dbId]);
  } catch (e) { console.error('Failed updating Deriv trade:', e.message); }
}
async function getRecentTradesFromDb(limit = 50) { const res = await db.query(`SELECT id, trade_number AS "tradeNumber", trade_date AS "date", entry_price AS "entryPrice", exit_price AS "exitPrice", qty, pnl_usdt AS "pnlUsdt", outcome, reason, closed_at AS "closedAt" FROM trade_journal ORDER BY id DESC LIMIT $1;`, [limit]); return res.rows; }
async function getRecentDerivTrades(limit = 50) {
  const res = await db.query(`SELECT id, trade_number AS "tradeNumber", trade_date AS "date", symbol, type, stake, entry_price AS "entryPrice", exit_price AS "exitPrice", pnl, outcome, contract_id AS "contractId", closed_at AS "closedAt", exit_reason AS "exitReason", peak_pnl AS "peakPnl", fall_from_peak AS "fallFromPeak", lowest_pnl AS "lowestPnl", steps, ticks, time_sec AS "timeSec", high_price AS "highPrice", low_price AS "lowPrice" FROM deriv_trades ORDER BY id DESC LIMIT $1;`, [limit]);
  return res.rows.map(r => ({ ...r, movement: { peakPnl: r.peakPnl, fallFromPeak: r.fallFromPeak, lowestPnl: r.lowestPnl, steps: r.steps ? r.steps.split(',').map(s => Number(s)) : [], ticks: r.ticks, timeSec: r.timeSec, high: r.highPrice, low: r.lowPrice } }));
}
async function getDailyReport(dateStr) { const res = await db.query(`SELECT COUNT(*)::int AS trades, COALESCE(SUM(pnl_usdt),0)::float AS total_pnl, COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins, COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses, COALESCE(SUM(CASE WHEN pnl_usdt>0 THEN pnl_usdt ELSE 0 END),0)::float AS gross_win, COALESCE(SUM(CASE WHEN pnl_usdt<0 THEN pnl_usdt ELSE 0 END),0)::float AS gross_loss FROM trade_journal WHERE trade_date = $1;`, [dateStr]); const r = res.rows[0]; return { date: dateStr, trades: r.trades, wins: r.wins, losses: r.losses, winRate: r.trades ? Number(((r.wins / r.trades) * 100).toFixed(1)) : 0, totalPnlUsdt: Number(r.total_pnl.toFixed(4)), grossWin: Number(r.gross_win.toFixed(4)), grossLoss: Number(r.gross_loss.toFixed(4)), verdict: r.total_pnl > 0 ? 'WIN DAY' : r.total_pnl < 0 ? 'LOSS DAY' : 'NO TRADES / BREAKEVEN' }; }
async function getDerivDailyReport(dateStr) { const res = await db.query(`SELECT COUNT(*)::int AS trades, COALESCE(SUM(pnl),0)::float AS total_pnl, COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins, COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses FROM deriv_trades WHERE trade_date = $1 AND outcome IN ('WIN','LOSS');`, [dateStr]); const r = res.rows[0]; return { date: dateStr, trades: r.trades, wins: r.wins, losses: r.losses, winRate: r.trades ? Number(((r.wins / r.trades) * 100).toFixed(1)) : 0, totalPnl: Number(r.total_pnl.toFixed(4)), verdict: r.total_pnl > 0 ? 'WIN DAY' : r.total_pnl < 0 ? 'LOSS DAY' : 'NO TRADES / BREAKEVEN' }; }
async function getWeeklyReport() { const res = await db.query(`SELECT trade_date AS date, COUNT(*)::int AS trades, COALESCE(SUM(pnl_usdt),0)::float AS total_pnl, COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins, COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses FROM trade_journal WHERE trade_date >= TO_CHAR((NOW() AT TIME ZONE 'Africa/Lagos') - INTERVAL '6 days', 'YYYY-MM-DD') GROUP BY trade_date ORDER BY trade_date ASC;`); const days = res.rows.map((d) => ({ date: d.date, trades: d.trades, wins: d.wins, losses: d.losses, totalPnlUsdt: Number(d.total_pnl.toFixed(4)) })); const totalPnl = days.reduce((a, d) => a + d.totalPnlUsdt, 0); const totalTrades = days.reduce((a, d) => a + d.trades, 0); const totalWins = days.reduce((a, d) => a + d.wins, 0); return { period: 'Last 7 Days', days, summary: { totalTrades, totalWins, totalLosses: totalTrades - totalWins, winRate: totalTrades ? Number(((totalWins / totalTrades) * 100).toFixed(1)) : 0, totalPnlUsdt: Number(totalPnl.toFixed(4)), verdict: totalPnl > 0 ? 'WIN WEEK' : totalPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK' } }; }
async function getDerivWeeklyReport() { const res = await db.query(`SELECT trade_date AS date, COUNT(*)::int AS trades, COALESCE(SUM(pnl),0)::float AS total_pnl, COALESCE(SUM(CASE WHEN outcome='WIN' THEN 1 ELSE 0 END),0)::int AS wins, COALESCE(SUM(CASE WHEN outcome='LOSS' THEN 1 ELSE 0 END),0)::int AS losses FROM deriv_trades WHERE trade_date >= TO_CHAR((NOW() AT TIME ZONE 'Africa/Lagos') - INTERVAL '6 days', 'YYYY-MM-DD') AND outcome IN ('WIN','LOSS') GROUP BY trade_date ORDER BY trade_date ASC;`); const days = res.rows.map((d) => ({ date: d.date, trades: d.trades, wins: d.wins, losses: d.losses, winRate: d.trades ? Number(((d.wins / d.trades) * 100).toFixed(1)) : 0, totalPnl: Number(d.total_pnl.toFixed(4)), verdict: d.total_pnl > 0 ? 'WIN DAY' : d.total_pnl < 0 ? 'LOSS DAY' : 'BREAKEVEN' })); const totalPnl = days.reduce((a, d) => a + d.totalPnl, 0); const totalTrades = days.reduce((a, d) => a + d.trades, 0); const totalWins = days.reduce((a, d) => a + d.wins, 0); return { period: 'Last 7 Days', days, summary: { totalTrades, totalWins, totalLosses: totalTrades - totalWins, winRate: totalTrades ? Number(((totalWins / totalTrades) * 100).toFixed(1)) : 0, totalPnl: Number(totalPnl.toFixed(4)), verdict: totalPnl > 0 ? 'WIN WEEK' : totalPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK' } }; }
async function getCombinedWeeklyReport() { const sol = await getWeeklyReport(); const derivW = await getDerivWeeklyReport(); const byDate = {}; for (const d of sol.days) byDate[d.date] = { date: d.date, solTrades: d.trades, solWins: d.wins, solLosses: d.losses, solPnl: d.totalPnlUsdt, derivTrades: 0, derivWins: 0, derivLosses: 0, derivPnl: 0 }; for (const d of derivW.days) { if (!byDate[d.date]) byDate[d.date] = { date: d.date, solTrades: 0, solWins: 0, solLosses: 0, solPnl: 0, derivTrades: 0, derivWins: 0, derivLosses: 0, derivPnl: 0 }; byDate[d.date].derivTrades = d.trades; byDate[d.date].derivWins = d.wins; byDate[d.date].derivLosses = d.losses; byDate[d.date].derivPnl = d.totalPnl; } const days = Object.values(byDate).sort((a, b) => a.date.localeCompare(b.date)).map((d) => ({ ...d, totalTrades: d.solTrades + d.derivTrades, totalWins: d.solWins + d.derivWins, totalLosses: d.solLosses + d.derivLosses, combinedPnl: Number((d.solPnl + d.derivPnl).toFixed(4)) })); const combinedPnl = Number((sol.summary.totalPnlUsdt + derivW.summary.totalPnl).toFixed(4)); const totalTrades = sol.summary.totalTrades + derivW.summary.totalTrades; const totalWins = sol.summary.totalWins + derivW.summary.totalWins; return { period: 'Last 7 Days', days, sol, deriv: derivW, summary: { totalTrades, totalWins, totalLosses: totalTrades - totalWins, winRate: totalTrades ? Number(((totalWins / totalTrades) * 100).toFixed(1)) : 0, solPnl: sol.summary.totalPnlUsdt, derivPnl: derivW.summary.totalPnl, combinedPnl, verdict: combinedPnl > 0 ? 'WIN WEEK' : combinedPnl < 0 ? 'LOSS WEEK' : 'BREAKEVEN WEEK' } }; }

function addLog(message) { const timestamp = new Date().toLocaleString('en-GB', { timeZone: DEFAULTS.TIMEZONE }); const entry = `[${timestamp} WAT] ${message}`; console.log(entry); state.logs.unshift(entry); if (state.logs.length > 100) state.logs.pop(); db.query('INSERT INTO bot_logs (message) VALUES ($1)', [entry]).catch(() => {}); }
function addLogThrottled(message) { if (Date.now() - lastWaitLogAt < 60000) return; lastWaitLogAt = Date.now(); addLog(message); }
function addDerivLog(message) { addLog(`[DERIV cryETHUSD] ${message}`); }
function getLagosTimeInfo() { const now = new Date(); const dateStr = now.toLocaleDateString('en-CA', { timeZone: DEFAULTS.TIMEZONE }); const hourStr = now.toLocaleTimeString('en-GB', { timeZone: DEFAULTS.TIMEZONE, hour: '2-digit', hour12: false }); return { dateStr, hour: parseInt(hourStr, 10) }; }
function getRollingAverage(prices) { if (!prices.length) return null; return r4(prices.reduce((a, p) => a + p, 0) / prices.length); }
function getAdaptiveLabel() { return 'SOLFDUSD DIP BUY -0.35% TRAILING REF + SELL +0.35% LIMIT_MAKER ZERO FEE + DROP GUARD -1.5% + FLOOR $56 + CEILING $71 + NO DAILY LIMIT 24/7'; }
function getFloorGuard(livePrice) { const blocked = Number(livePrice) <= DEFAULTS.MIN_PRICE_FLOOR; return { blocked, floor: DEFAULTS.MIN_PRICE_FLOOR, priceNow: Number(livePrice), reason: blocked ? `SOL $${Number(livePrice).toFixed(4)} <= $${DEFAULTS.MIN_PRICE_FLOOR.toFixed(2)} Floor - DO NOT BUY` : 'Floor Guard OK' }; }
function getCeilingGuard(livePrice) { const blocked = Number(livePrice) > DEFAULTS.MAX_AUTO_BUY_PRICE; return { blocked, ceiling: DEFAULTS.MAX_AUTO_BUY_PRICE, priceNow: Number(livePrice), reason: blocked ? `SOL $${Number(livePrice).toFixed(4)} > $${DEFAULTS.MAX_AUTO_BUY_PRICE.toFixed(2)} Ceiling - AUTO BUY BLOCKED` : 'Ceiling Guard OK' }; }
function getDropGuard(livePrice) { const history = state.priceHistory || []; if (history.length < 120) return { blocked: false, dropPct: 0, price10mAgo: null, priceNow: livePrice, reason: 'Not enough 10m data yet' }; const price10mAgo = Number(history[history.length - 120]); const priceNow = Number(livePrice); const dropPct = Number((((priceNow - price10mAgo) / price10mAgo) * 100).toFixed(3)); const blocked = dropPct < -(DEFAULTS.DROP_GUARD_PERCENT * 100); return { blocked, dropPct, price10mAgo, priceNow, reason: blocked ? 'Price dropped more than -1.5% in 10m' : 'Drop Guard OK' }; }
function getHardSellInfo() {
  if (!state.inPosition || !state.entryPrice || !state.purchasedQty) return { hardSell1Price: null, hardSell1ProfitGross: null, hardSell1ProfitNet: null, hardSell2Price: null, hardSell2ProfitGross: null, hardSell2ProfitNet: null, trailingActive: false, trailingStopPrice: null, distanceToHardSell1Usdt: null, distanceToHardSell1Percent: null, hardSell1Text: 'No position', hardSell2Text: 'No position', trailStartPrice: null, trailStartProfitGross: null, trailStartProfitNet: null, trailingStopProfitGross: null, trailingStopProfitNet: null, trailStartText: 'SELL +0.35% LIMIT_MAKER', trailStopText: 'NO TRAIL' };
  const entry = Number(state.entryPrice), qty = Number(state.purchasedQty), now = Number(state.lastPrice || entry);
  const hs1 = r4(entry * (1 + DEFAULTS.HARD_SELL_1_PERCENT));
  const net = Number(((hs1 - entry) * qty).toFixed(4));
  return { hardSell1Price: hs1, hardSell1ProfitGross: net, hardSell1ProfitNet: net, hardSell2Price: hs1, hardSell2ProfitGross: net, hardSell2ProfitNet: net, trailingActive: false, trailingStopPrice: null, distanceToHardSell1Usdt: Number(((hs1 - now) * qty).toFixed(4)), distanceToHardSell1Percent: Number((((hs1 - now) / entry) * 100).toFixed(3)), hardSell1Text: `SELL at $${hs1} (+0.35%) LIMIT_MAKER - Need +$${Math.max(0, hs1 - now).toFixed(4)} more`, hardSell2Text: `SELL at $${hs1} (+0.35%)`, trailStartPrice: hs1, trailStartProfitGross: net, trailStartProfitNet: net, trailingStopProfitGross: null, trailingStopProfitNet: null, trailStartText: `SELL at $${hs1} (+0.35%)`, trailStopText: 'NO TRAIL' };
}
function getTrailingInfo() { return getHardSellInfo(); }
async function resetDailyStats(newDateStr) {
  if (state.currentDate) { try { const y = await getDailyReport(state.currentDate); addLog(`DAILY REPORT SOL ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnlUsdt} | ${y.verdict}`); } catch {} }
  // 24/7: counters reset for records only, reference/position/orders NOT reset, NO daily limit
  state.currentDate = newDateStr; state.tradesToday = 0; state.consecutiveLosses = 0; state.winsToday = 0; state.lossesToday = 0; state.dailyPnlUsdt = 0; state.maxDailyLossUsdt = 999999; state.adaptiveMode = 'DIP_0.35_FDUSD';
  addLog(`New trading day (${newDateStr}) counters reset for records. SOLFDUSD DIP -0.35% trailing + SELL +0.35% LIMIT_MAKER | NO DAILY LIMIT 24/7 | Cooldown 1m`);
  await saveStateToDb();
}
async function setReferencePrice(price) { state.referencePrice = r4(price); state.buyTargetPrice = r4(price * (1 - DEFAULTS.DIP_BUY_PERCENT)); addLog(`Reference $${state.referencePrice} | DIP BUY target $${state.buyTargetPrice} (-0.35%)`); await saveStateToDb(); }

setDerivDeps({ addDerivLog, saveDerivToDb, getDerivDailyReport, insertDerivTrade, updateDerivTradeResult, getLagosTimeInfo, isSolRunning: () => state.isRunning });

function calcLiveProfit() {
  const dailyClosed = Number(state.dailyPnlUsdt || 0), trailing = getHardSellInfo();
  if (!state.inPosition || !state.entryPrice || !state.lastPrice || !state.purchasedQty) return { status: state.pendingBuyOrderId ? 'BUY_ORDER_WAITING' : 'WAITING', statusText: state.pendingBuyOrderId ? `LIMIT_MAKER BUY waiting $${state.pendingBuyPrice}` : 'Waiting for Dip -0.35%...', entryPrice: null, currentPrice: state.lastPrice, qty: 0, buyValue: 0, currentValue: 0, grossProfitUsdt: 0, grossPercent: 0, feesUsdt: 0, netProfitUsdt: 0, netPercent: 0, totalAmountPercent: 0, feeCovered: true, needToCoverFeesUsdt: 0, priceToCoverFees: null, dailyPnlClosed: dailyClosed, combinedWithDay: Number(dailyClosed.toFixed(4)), dayLossCovered: dailyClosed >= 0, needToCoverDayLossUsdt: dailyClosed < 0 ? Math.abs(dailyClosed) : 0, priceToCoverDayLoss: null, distanceToSlUsdt: null, distanceToSlPercent: null, panicLevel: 'WAITING', panicText: 'No position - LIMIT_MAKER dip buy -0.35%', trailing, pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice, pendingSellOrderId: state.pendingSellOrderId, pendingSellPrice: state.pendingSellPrice };
  const entry = Number(state.entryPrice), now = Number(state.lastPrice), qty = Number(state.purchasedQty);
  const buyValue = entry * qty, currentValue = now * qty;
  const gross = Number(((now - entry) * qty).toFixed(4));
  const combinedWithDay = Number((dailyClosed + gross).toFixed(4));
  return { status: 'HOLDING', statusText: state.pendingSellOrderId ? `LIMIT_MAKER SELL waiting $${state.pendingSellPrice}` : 'Holding...', entryPrice: entry, currentPrice: now, qty, buyValue: Number(buyValue.toFixed(4)), currentValue: Number(currentValue.toFixed(4)), grossProfitUsdt: gross, grossPercent: Number((((now - entry) / entry) * 100).toFixed(3)), feesUsdt: 0, netProfitUsdt: gross, netPercent: Number(((gross / buyValue) * 100).toFixed(3)), totalAmountPercent: Number((((currentValue - buyValue) / buyValue) * 100).toFixed(3)), feeCovered: true, needToCoverFeesUsdt: 0, priceToCoverFees: null, dailyPnlClosed: dailyClosed, combinedWithDay, dayLossCovered: combinedWithDay >= 0, needToCoverDayLossUsdt: combinedWithDay < 0 ? Math.abs(combinedWithDay) : 0, priceToCoverDayLoss: null, distanceToSlUsdt: null, distanceToSlPercent: null, stopLossPrice: null, takeProfitPrice: state.hardSell1Price, hardSell1Price: state.hardSell1Price, hardSell2Price: state.hardSell1Price, panicLevel: gross < 0 ? 'YELLOW' : 'GREEN', panicText: gross < 0 ? 'WATCH - NO SL, hold until SELL +0.35%' : 'HOLD - in profit, zero fee', trailing, pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice, pendingSellOrderId: state.pendingSellOrderId, pendingSellPrice: state.pendingSellPrice };
}
async function getRealAccountBalance() {
  try {
    const data = await binanceSignedRequest('GET', '/v3/account');
    const balances = data.balances || [];
    const q = balances.find(b => b.asset === DEFAULTS.QUOTE_ASSET), sol = balances.find(b => b.asset === 'SOL');
    const qFree = q ? parseFloat(q.free) : 0, qLocked = q ? parseFloat(q.locked) : 0;
    const solFree = sol ? parseFloat(sol.free) : 0, solLocked = sol ? parseFloat(sol.locked) : 0;
    const solTotal = solFree + solLocked, lastPrice = Number(state.lastPrice || 0);
    const solValueUsdt = Number((solTotal * lastPrice).toFixed(4));
    // usdt* fields kept for dashboard, values are FDUSD now
    return { available: true, network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE', quoteAsset: 'FDUSD', fdusdFree: Number(qFree.toFixed(4)), fdusdLocked: Number(qLocked.toFixed(4)), fdusdTotal: Number((qFree + qLocked).toFixed(4)), usdtFree: Number(qFree.toFixed(4)), usdtLocked: Number(qLocked.toFixed(4)), usdtTotal: Number((qFree + qLocked).toFixed(4)), solFree: Number(solFree.toFixed(4)), solLocked: Number(solLocked.toFixed(4)), solTotal: Number(solTotal.toFixed(4)), solPrice: lastPrice, solValueUsdt, totalValueUsdt: Number((qFree + qLocked + solValueUsdt).toFixed(4)), note: USE_BINANCE_TESTNET ? 'Testnet fake balance FDUSD' : 'Real Live FDUSD balance' };
  } catch (err) { return { available: false, network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE', quoteAsset: 'FDUSD', fdusdFree: 0, fdusdLocked: 0, fdusdTotal: 0, usdtFree: 0, usdtLocked: 0, usdtTotal: 0, solFree: 0, solLocked: 0, solTotal: 0, solPrice: Number(state.lastPrice || 0), solValueUsdt: 0, totalValueUsdt: 0, note: 'Balance unavailable: ' + err.message }; }
}

async function fetchLivePrice() { const data = await binancePublicRequest('/v3/ticker/price', { symbol: DEFAULTS.SYMBOL }); const price = parseFloat(data.price); if (!Number.isFinite(price) || price <= 0) throw new Error('Ticker fetch failed'); return price; }
async function getBalance(asset) { const data = await binanceSignedRequest('GET', '/v3/account'); const a = (data.balances || []).find(b => b.asset === asset); return a ? parseFloat(a.free) : 0; }
const getSolAvailableBalance = () => getBalance('SOL');
const getUsdtAvailableBalance = () => getBalance(DEFAULTS.QUOTE_ASSET); // FDUSD, name kept
async function getOrder(orderId) { return binanceSignedRequest('GET', '/v3/order', { symbol: DEFAULTS.SYMBOL, orderId: String(orderId) }); }
async function cancelOrder(orderId) { try { return await binanceSignedRequest('DELETE', '/v3/order', { symbol: DEFAULTS.SYMBOL, orderId: String(orderId) }); } catch (e) { addLog(`Cancel order ${orderId} failed/ignored: ${e.message}`); return null; } }

async function placeLimitMakerBuy(price, source = 'AUTO') {
  const dashboardAmount = Number(state.tradeAmountUsdt || DEFAULTS.TRADE_AMOUNT_USDT);
  const freeQuote = await getUsdtAvailableBalance();
  const amount = Number(Math.min(dashboardAmount, freeQuote * 0.99).toFixed(2));
  if (amount < DEFAULTS.MIN_TRADE_USDT) throw new Error(`Amount $${amount} < $${DEFAULTS.MIN_TRADE_USDT}. Need FDUSD. Free FDUSD $${freeQuote.toFixed(2)} Dashboard $${dashboardAmount.toFixed(2)}`);
  const qty = floorQty(amount / price);
  if (qty <= 0 || qty * price < 5.10) throw new Error(`Qty/notional too small qty=${qty} price=${price}`);
  const order = await binanceSignedRequest('POST', '/v3/order', { symbol: DEFAULTS.SYMBOL, side: 'BUY', type: 'LIMIT_MAKER', quantity: qty.toString(), price: orderPrice(price) });
  state.pendingBuyOrderId = order.orderId; state.pendingBuyPrice = Number(orderPrice(price)); state.pendingBuyQty = qty;
  addLog(`${source} LIMIT_MAKER BUY placed ${qty} SOL @ $${state.pendingBuyPrice} order ${order.orderId} | SELL target after fill +0.35%`);
  await saveStateToDb();
  return order;
}
async function placeLimitMakerSell() {
  if (!state.inPosition || !state.entryPrice || !state.purchasedQty || state.pendingSellOrderId) return;
  const sellPrice = Number(orderPrice(state.entryPrice * (1 + DEFAULTS.TAKE_PROFIT_PERCENT)));
  // If price already above sell price, LIMIT_MAKER would reject as taker; nudge above live price
  const safePrice = state.lastPrice && sellPrice <= state.lastPrice ? Number(orderPrice(state.lastPrice + 0.01)) : sellPrice;
  const qty = floorQty(state.purchasedQty);
  const order = await binanceSignedRequest('POST', '/v3/order', { symbol: DEFAULTS.SYMBOL, side: 'SELL', type: 'LIMIT_MAKER', quantity: qty.toString(), price: orderPrice(safePrice) });
  state.pendingSellOrderId = order.orderId; state.pendingSellPrice = safePrice;
  state.hardSell1Price = safePrice; state.hardSell2Price = safePrice; state.takeProfitPrice = safePrice;
  addLog(`LIMIT_MAKER SELL placed ${qty} SOL @ $${safePrice} (+0.35%) order ${order.orderId} zero maker fee`);
  await saveStateToDb();
}
async function onBuyFilled(order) {
  const execQty = parseFloat(order.executedQty || '0'), cumQuote = parseFloat(order.cummulativeQuoteQty || '0');
  const entry = execQty > 0 && cumQuote > 0 ? cumQuote / execQty : Number(order.price);
  state.inPosition = true; state.entryPrice = r4(entry); state.highestPriceSinceEntry = state.entryPrice;
  state.purchasedQty = floorQty(execQty || state.pendingBuyQty);
  state.hardSell1Price = r4(state.entryPrice * 1.0035); state.hardSell2Price = state.hardSell1Price; state.takeProfitPrice = state.hardSell1Price;
  state.pendingBuyOrderId = null; state.pendingBuyPrice = null; state.pendingBuyQty = 0;
  addLog(`BOUGHT FILLED ${state.purchasedQty} SOL @ $${state.entryPrice} | SELL +0.35% $${state.hardSell1Price} | NO SL`);
  await saveStateToDb();
  await placeLimitMakerSell();
}
async function recordSell(actualExitPrice, qtyToSell, reason) {
  const entryRef = state.entryPrice || actualExitPrice;
  const netPnl = Number(((actualExitPrice - entryRef) * qtyToSell).toFixed(4)); // zero maker fee; panic market may differ
  const isWin = netPnl >= 0;
  state.tradesToday += 1; state.dailyPnlUsdt = Number((state.dailyPnlUsdt + netPnl).toFixed(4));
  if (isWin) { state.winsToday += 1; state.consecutiveLosses = 0; } else { state.lossesToday += 1; state.consecutiveLosses += 1; }
  await insertTradeToDb({ tradeNumber: state.tradesToday, date: state.currentDate, entryPrice: entryRef, exitPrice: r4(actualExitPrice), qty: qtyToSell, pnlUsdt: netPnl, outcome: isWin ? 'WIN' : 'LOSS', reason, closedAt: new Date().toISOString() });
  addLog(`SOLD ${qtyToSell} SOL @ $${r4(actualExitPrice)} | ${isWin ? 'WIN' : 'LOSS'} ($${netPnl}) | Daily PnL $${state.dailyPnlUsdt} | NO DAILY LIMIT`);
  state.lastTradeOutcome = isWin ? 'WIN' : 'LOSS';
  state.inPosition = false; state.entryPrice = null; state.highestPriceSinceEntry = null; state.takeProfitPrice = null; state.hardSell1Price = null; state.hardSell2Price = null; state.purchasedQty = 0;
  state.pendingSellOrderId = null; state.pendingSellPrice = null;
  state.referencePrice = r4(actualExitPrice); state.buyTargetPrice = r4(actualExitPrice * (1 - DEFAULTS.DIP_BUY_PERCENT));
  state.cooldownUntil = Date.now() + DEFAULTS.COOLDOWN_MINUTES * 60 * 1000;
  addLog(`Cooldown 1m. Reference $${state.referencePrice} | Next DIP BUY $${state.buyTargetPrice} (-0.35% trailing)`);
  await saveStateToDb();
}
async function clearStuckPosition(currentPrice, reasonSuffix) {
  if (state.pendingSellOrderId) await cancelOrder(state.pendingSellOrderId);
  if (state.pendingBuyOrderId) await cancelOrder(state.pendingBuyOrderId);
  state.pendingBuyOrderId = null; state.pendingBuyPrice = null; state.pendingBuyQty = 0;
  if (state.inPosition) await recordSell(currentPrice, Number(state.purchasedQty || 0), reasonSuffix);
  else { state.pendingSellOrderId = null; state.pendingSellPrice = null; state.referencePrice = r4(currentPrice); state.buyTargetPrice = r4(currentPrice * 0.9965); state.cooldownUntil = Date.now() + 60000; await saveStateToDb(); }
}
// Manual buy = LIMIT_MAKER just below live price; panic sell = cancel maker sell + MARKET sell
async function executeMarketBuy(currentPrice, source = 'AUTO') {
  if (state.pendingBuyOrderId) await cancelOrder(state.pendingBuyOrderId);
  state.pendingBuyOrderId = null;
  const price = source === 'MANUAL' ? currentPrice - 0.01 : state.buyTargetPrice;
  await placeLimitMakerBuy(price, source);
}
async function executeMarketSell(currentPrice, reason) {
  if (state.pendingSellOrderId) { await cancelOrder(state.pendingSellOrderId); state.pendingSellOrderId = null; state.pendingSellPrice = null; await new Promise(r => setTimeout(r, 1000)); }
  const solBal = await getSolAvailableBalance();
  const qtyToSell = floorQty(Math.min(solBal, state.purchasedQty || solBal));
  if (qtyToSell <= 0 || qtyToSell * currentPrice < 5.10) { addLog('Panic sell dust/no SOL, clearing state'); await clearStuckPosition(currentPrice, reason + ' + DUST_CLEARED'); return; }
  const order = await binanceSignedRequest('POST', '/v3/order', { symbol: DEFAULTS.SYMBOL, side: 'SELL', type: 'MARKET', quantity: qtyToSell.toString() });
  const execQty = parseFloat(order.executedQty || '0'), cumQuote = parseFloat(order.cummulativeQuoteQty || '0');
  const exit = execQty > 0 && cumQuote > 0 ? cumQuote / execQty : currentPrice;
  await recordSell(exit, qtyToSell, reason);
}

async function runTradingCycle() {
  if (!state.isRunning || cycleBusy) return;
  cycleBusy = true;
  try {
    const { dateStr } = getLagosTimeInfo(); if (state.currentDate !== dateStr) await resetDailyStats(dateStr);
    const livePrice = await fetchLivePrice(); state.lastPrice = livePrice;
    state.priceHistory.push(livePrice); if (state.priceHistory.length > DEFAULTS.PRICE_WINDOW_SIZE) state.priceHistory.shift();

    // Check pending SELL fill
    if (state.inPosition && state.pendingSellOrderId) {
      const o = await getOrder(state.pendingSellOrderId);
      if (o.status === 'FILLED') { const q = parseFloat(o.executedQty), cq = parseFloat(o.cummulativeQuoteQty); await recordSell(q > 0 && cq > 0 ? cq / q : parseFloat(o.price), floorQty(q), 'SELL +0.35% LIMIT_MAKER'); await saveStateToDb(); return; }
      if (['CANCELED','REJECTED','EXPIRED'].includes(o.status)) { state.pendingSellOrderId = null; state.pendingSellPrice = null; addLog(`Sell order ${o.status}, will replace`); }
    }
    if (state.inPosition && state.entryPrice) {
      if (!state.highestPriceSinceEntry || livePrice > state.highestPriceSinceEntry) state.highestPriceSinceEntry = livePrice;
      if (!state.pendingSellOrderId) await placeLimitMakerSell();
      addLogThrottled(`Holding SOLFDUSD Now $${livePrice.toFixed(4)} Entry $${state.entryPrice} SELL $${state.pendingSellPrice || state.hardSell1Price} (+0.35%) NO SL`);
      await saveStateToDb(); return;
    }
    // Check pending BUY fill
    if (state.pendingBuyOrderId) {
      const o = await getOrder(state.pendingBuyOrderId);
      if (o.status === 'FILLED') { await onBuyFilled(o); return; }
      if (['CANCELED','REJECTED','EXPIRED'].includes(o.status)) { state.pendingBuyOrderId = null; state.pendingBuyPrice = null; addLog(`Buy order ${o.status}, will replace if guards ok`); }
      else if (parseFloat(o.executedQty || '0') > 0) { addLogThrottled(`Buy partially filled ${o.executedQty}/${o.origQty}, waiting`); await saveStateToDb(); return; }
    }
    if (state.cooldownUntil && Date.now() < state.cooldownUntil) {
      if (!state.referencePrice || livePrice > state.referencePrice) { state.referencePrice = r4(livePrice); state.buyTargetPrice = r4(livePrice * 0.9965); }
      addLogThrottled(`COOLDOWN 1m Price $${livePrice.toFixed(4)} Ref $${state.referencePrice} Next DIP $${state.buyTargetPrice}`);
      await saveStateToDb(); return;
    }
    if (!state.referencePrice) { await setReferencePrice(livePrice); return; }
    // Trailing reference up
    if (livePrice > state.referencePrice) {
      const oldTarget = state.buyTargetPrice;
      state.referencePrice = r4(livePrice); state.buyTargetPrice = r4(livePrice * 0.9965);
      // Replace resting buy only if target moved at least $0.03 to avoid spam
      if (state.pendingBuyOrderId && Math.abs(state.buyTargetPrice - oldTarget) >= 0.03) {
        await cancelOrder(state.pendingBuyOrderId); state.pendingBuyOrderId = null; state.pendingBuyPrice = null;
        addLog(`Reference trailed up $${state.referencePrice} New DIP target $${state.buyTargetPrice}, replacing buy order`);
      }
    }
    const floorGuard = getFloorGuard(livePrice), ceilingGuard = getCeilingGuard(livePrice), dropGuard = getDropGuard(livePrice);
    if (floorGuard.blocked || ceilingGuard.blocked || dropGuard.blocked) {
      if (state.pendingBuyOrderId) { await cancelOrder(state.pendingBuyOrderId); state.pendingBuyOrderId = null; state.pendingBuyPrice = null; }
      addLogThrottled(`GUARD BLOCKED Floor=${floorGuard.blocked} Ceiling=${ceilingGuard.blocked} Drop=${dropGuard.blocked} (${dropGuard.dropPct}%/10m) Price $${livePrice.toFixed(4)}`);
      await saveStateToDb(); return;
    }
    if (!state.pendingBuyOrderId) {
      // Resting LIMIT_MAKER at dip target. If price already below target, place 0.01 below live to stay maker.
      const buyPrice = livePrice <= state.buyTargetPrice ? livePrice - 0.01 : state.buyTargetPrice;
      await placeLimitMakerBuy(buyPrice, 'AUTO');
    } else {
      addLogThrottled(`WAITING DIP Ref $${state.referencePrice} Now $${livePrice.toFixed(4)} BUY order $${state.pendingBuyPrice} (-0.35%)`);
    }
    await saveStateToDb();
  } catch (error) { addLog(`ERROR in trading cycle: ${error.message}`); await saveStateToDb(); }
  finally { cycleBusy = false; }
}

function requireAdminAuth(req, res, next) { const secret = process.env.ADMIN_SECRET; if (!secret) return res.status(500).json({ error: 'ADMIN_SECRET is not configured on the server.' }); const headerSecret = req.headers['x-admin-secret'] || req.headers['x-admin-key']; const authHeader = req.headers['authorization']; const bearerToken = authHeader && authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : null; const queryKey = req.query.key || req.query.adminKey; const provided = headerSecret || bearerToken || queryKey; if (!provided || provided !== secret) return res.status(401).json({ error: 'Unauthorized: invalid or missing admin secret.' }); next(); }

app.get('/', (req, res) => { res.json({ service: 'SOLFDUSD + Deriv cryETHUSD Bot - V16.0 - SOL DIP -0.35% trailing SELL +0.35% LIMIT_MAKER ZERO FEE NO DAILY LIMIT 24/7 + DERIV V15.0 UNTOUCHED', network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE', derivMode: DERIV_MODE, derivSymbol: DERIV_DEFAULTS.SYMBOL, status: state.isRunning ? 'RUNNING' : 'PAUSED', dateWAT: state.currentDate, lastPrice: state.lastPrice, inPosition: state.inPosition, referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice, pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice, pendingSellOrderId: state.pendingSellOrderId, pendingSellPrice: state.pendingSellPrice, deriv: deriv, derivRisk: getDerivRisk() }); });

app.get('/api/admin/dashboard', requireAdminAuth, async (req, res) => {
  try {
    const trades = await getRecentTradesFromDb(50); const derivTrades = await getRecentDerivTrades(50);
    const dailyReport = state.currentDate ? await getDailyReport(state.currentDate) : null;
    const derivDailyReport = deriv.currentDate ? await getDerivDailyReport(deriv.currentDate) : null;
    const weeklyReport = await getWeeklyReport(); const derivWeeklyReport = await getDerivWeeklyReport(); const combinedWeeklyReport = await getCombinedWeeklyReport();
    const liveProfit = calcLiveProfit(); const accountBalance = await getRealAccountBalance(); const trailing = getHardSellInfo();
    const dropGuard = getDropGuard(state.lastPrice || 0); const floorGuard = getFloorGuard(state.lastPrice || 0); const ceilingGuard = getCeilingGuard(state.lastPrice || 0);
    res.json({
      network: USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE', status: state.isRunning ? 'RUNNING' : 'PAUSED',
      config: { symbol: DEFAULTS.SYMBOL, quoteAsset: 'FDUSD', tradeAmountUsdt: state.tradeAmountUsdt, maxDailyLossUsdt: null, dailyLimit: 'NONE - 24/7', requireBounceTick: state.requireBounceTick, dipBuyPercent: DEFAULTS.DIP_BUY_PERCENT, takeProfitPercent: DEFAULTS.TAKE_PROFIT_PERCENT, hardSell1Percent: DEFAULTS.HARD_SELL_1_PERCENT, hardSell2Percent: DEFAULTS.HARD_SELL_2_PERCENT, stopLossPercent: null, cooldownMinutes: DEFAULTS.COOLDOWN_MINUTES, maxTradesPerDay: 'UNLIMITED - 24/7 NO DAILY PROFIT/LOSS LIMIT (1m cooldown)', maxConsecutiveLosses: null, activeHoursWAT: '24/7 - No Restriction', adaptiveMode: 'DIP_0.35_FDUSD', adaptiveLabel: getAdaptiveLabel(), lastTradeOutcome: state.lastTradeOutcome, dropGuardPercent: DEFAULTS.DROP_GUARD_PERCENT, dropGuardThreshold: '-1.5% in 10m', minPriceFloor: DEFAULTS.MIN_PRICE_FLOOR, floorGuard: 'DO NOT BUY if SOL <= $56.00', maxAutoBuyPrice: DEFAULTS.MAX_AUTO_BUY_PRICE, ceilingGuard: 'DO NOT AUTO-BUY if SOL > $71.00 - MANUAL BYPASSES', feeRatePerSide: 0, orderType: 'LIMIT_MAKER', derivDailyProfit: DERIV_DEFAULTS.DAILY_PROFIT, derivDailyLoss: DERIV_DEFAULTS.DAILY_LOSS, derivSessionProfit: DERIV_DEFAULTS.SESSION_PROFIT, derivSessionLoss: DERIV_DEFAULTS.SESSION_LOSS, derivMultiplier: DERIV_DEFAULTS.MULTIPLIER, derivStake: DERIV_DEFAULTS.STAKE, derivStopLoss: DERIV_DEFAULTS.STOP_LOSS, derivLockAt: DERIV_DEFAULTS.LOCK_AT, derivLockStep: DERIV_DEFAULTS.LOCK_STEP, derivLockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, derivVolMinPct: DERIV_DEFAULTS.VOLATILITY_MIN_PCT, derivVolTicks: DERIV_DEFAULTS.VOLATILITY_TICKS, derivEmaPeriod: DERIV_DEFAULTS.EMA_PERIOD, derivBreakoutLookback: DERIV_DEFAULTS.BREAKOUT_LOOKBACK, derivMode: 'MULT ONLY x100 VOL-GATED TREND CONTINUATION' },
      market: { dateWAT: state.currentDate, lastPrice: state.lastPrice, rollingAvg: getRollingAverage(state.priceHistory), rollingAvg10m: getRollingAverage(state.priceHistory.slice(-DEFAULTS.PRICE_WINDOW_10M)), referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice, cooldownUntil: state.cooldownUntil, dropGuard, floorGuard, ceilingGuard, price10mAgo: dropGuard.price10mAgo, dropPct10m: dropGuard.dropPct, pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice, pendingSellOrderId: state.pendingSellOrderId, pendingSellPrice: state.pendingSellPrice },
      position: { inPosition: state.inPosition, entryPrice: state.entryPrice, highestPriceSinceEntry: state.highestPriceSinceEntry, trailingActive: false, takeProfitPrice: state.takeProfitPrice, stopLossPrice: null, hardSell1Price: state.hardSell1Price, hardSell2Price: state.hardSell2Price, purchasedQty: state.purchasedQty, trailing, pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice, pendingSellOrderId: state.pendingSellOrderId, pendingSellPrice: state.pendingSellPrice },
      liveProfit, trailing, hardSellInfo: trailing, dropGuard, floorGuard, ceilingGuard, accountBalance,
      statsToday: { trades: state.tradesToday, wins: state.winsToday, losses: state.lossesToday, consecutiveLosses: state.consecutiveLosses, dailyPnlUsdt: state.dailyPnlUsdt },
      dailyReport, derivDailyReport, weeklyReport, derivWeeklyReport, combinedWeeklyReport, trades, logs: state.logs,
      deriv: { enabled: deriv.enabled, connected: deriv.connected, mode: DERIV_MODE, pollCount: deriv.pollCount, lastPollAt: deriv.lastPollAt, lastPollError: deriv.lastPollError, symbol: DERIV_DEFAULTS.SYMBOL, loginid: deriv.loginid, balance: deriv.balance, currency: deriv.currency, lastPrice: deriv.lastPrice, referencePrice: deriv.referencePrice, inTrade: deriv.inTrade, currentType: deriv.currentType, currentContractId: deriv.currentContractId, stake: DERIV_DEFAULTS.STAKE, currentStake: deriv.currentStake, multiplier: DERIV_DEFAULTS.MULTIPLIER, entryPrice: deriv.entryPrice, livePnl: deriv.livePnl, peakPnl: deriv.peakPnl, stepLockLevel: deriv.stepLockLevel, tradePeakPrice: deriv.tradePeakPrice, tradeLowPrice: deriv.tradeLowPrice, tradeTickCount: deriv.tradeTickCount, tradePeakPnl: deriv.tradePeakPnl, tradeFallFromPeak: deriv.tradeFallFromPeak, tradeLowestPnl: deriv.tradeLowestPnl, tradeStepHistory: deriv.tradeStepHistory, tradeStartedAt: deriv.tradeStartedAt, tradeMode: deriv.tradeMode, stopLoss: DERIV_DEFAULTS.STOP_LOSS, lockAt: DERIV_DEFAULTS.LOCK_AT, lockStep: DERIV_DEFAULTS.LOCK_STEP, lockBuffer: DERIV_DEFAULTS.LOCK_BUFFER, risk: getDerivRisk(), ema20: deriv.ema20 ?? deriv.ema20Value ?? null, ema20Value: deriv.ema20Value ?? deriv.ema20 ?? null, volatilityPct: deriv.volatilityPct ?? null, volatilityMinPct: DERIV_DEFAULTS.VOLATILITY_MIN_PCT, volatilityTicks: DERIV_DEFAULTS.VOLATILITY_TICKS, lastEntryKind: deriv.lastEntryKind ?? null, derivRealPnl: deriv.derivRealPnl ?? null, derivEntrySpot: deriv.derivEntrySpot ?? null, sessionProfit: DERIV_DEFAULTS.SESSION_PROFIT, sessionLoss: DERIV_DEFAULTS.SESSION_LOSS, sessionId: deriv.sessionId, sessionEndsAt: deriv.sessionEndsAt, sessionPnl: deriv.sessionPnl, sessionTrades: deriv.sessionTrades, sessionWins: deriv.sessionWins, sessionLosses: deriv.sessionLosses, sessionStoppedReason: deriv.sessionStoppedReason, signal: deriv.lastSignal, lastResult: deriv.lastResult, tradesToday: deriv.tradesToday, winsToday: deriv.winsToday, lossesToday: deriv.lossesToday, consecutiveLosses: deriv.consecutiveLosses, dailyPnl: deriv.dailyPnl, cooldownUntil: deriv.cooldownUntil, isRunning: deriv.isRunning, dailyStoppedReason: deriv.dailyStoppedReason, trades: derivTrades, dailyReport: derivDailyReport },
    });
  } catch (err) { res.status(500).json({ error: err.message }); }
});

app.get('/api/admin/report/daily', requireAdminAuth, async (req, res) => { try { const date = req.query.date || state.currentDate || getLagosTimeInfo().dateStr; const report = await getDailyReport(date); const derivReport = await getDerivDailyReport(date); res.json({ sol: report, deriv: derivReport, combinedPnl: Number((report.totalPnlUsdt + derivReport.totalPnl).toFixed(4)) }); } catch (err) { res.status(500).json({ error: err.message }); } });
app.get('/api/admin/report/weekly', requireAdminAuth, async (req, res) => { try { res.json(await getCombinedWeeklyReport()); } catch (err) { res.status(500).json({ error: err.message }); } });
app.get('/api/admin/report/deriv-weekly', requireAdminAuth, async (req, res) => { try { res.json(await getDerivWeeklyReport()); } catch (err) { res.status(500).json({ error: err.message }); } });

app.post('/api/admin/config', requireAdminAuth, async (req, res) => { try { const { tradeAmountUsdt, requireBounceTick } = req.body || {}; if (tradeAmountUsdt !== undefined) { const amt = Number(tradeAmountUsdt); if (!Number.isFinite(amt) || amt < 5) return res.status(400).json({ error: 'tradeAmountUsdt must be >= 5.' }); state.tradeAmountUsdt = Number(amt.toFixed(2)); } if (requireBounceTick !== undefined) state.requireBounceTick = Boolean(requireBounceTick); state.maxDailyLossUsdt = 999999; addLog(`Admin config tradeAmount=$${state.tradeAmountUsdt} FDUSD NO DAILY LIMIT`); await saveStateToDb(); res.json({ message: 'Configuration updated', tradeAmountUsdt: state.tradeAmountUsdt, maxDailyLossUsdt: null, requireBounceTick: state.requireBounceTick }); } catch (err) { res.status(500).json({ error: err.message }); } });
app.post('/api/admin/pause', requireAdminAuth, async (req, res) => { state.isRunning = false; setDerivState({ isRunning: false }); addLog('Bot PAUSED (SOL + Deriv). Open LIMIT_MAKER orders NOT cancelled.'); await saveStateToDb(); await saveDerivToDb(); res.json({ message: 'Bot paused', isRunning: state.isRunning }); });
app.post('/api/admin/resume', requireAdminAuth, async (req, res) => { state.isRunning = true; setDerivState({ isRunning: true, cooldownUntil: null }); state.cooldownUntil = null; addLog('Bot RESUMED (SOL + Deriv)'); await saveStateToDb(); await saveDerivToDb(); res.json({ message: 'Bot resumed', isRunning: state.isRunning }); });
app.post('/api/admin/reset-anchor', requireAdminAuth, async (req, res) => { try { if (state.inPosition) return res.status(400).json({ error: 'Cannot reset anchor while holding.' }); if (state.pendingBuyOrderId) { await cancelOrder(state.pendingBuyOrderId); state.pendingBuyOrderId = null; state.pendingBuyPrice = null; } const price = await fetchLivePrice(); state.lastPrice = price; await setReferencePrice(price); res.json({ message: 'Reference reset', referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice }); } catch (err) { res.status(500).json({ error: err.message }); } });
app.post('/api/admin/manual-buy', requireAdminAuth, async (req, res) => { try { if (state.inPosition) return res.status(400).json({ error: 'Already in position.' }); const price = await fetchLivePrice(); state.lastPrice = price; if (getFloorGuard(price).blocked) return res.status(400).json({ error: `Manual Buy blocked floor $56 price $${price}` }); await executeMarketBuy(price, 'MANUAL'); res.json({ message: 'Manual LIMIT_MAKER Buy placed', pendingBuyOrderId: state.pendingBuyOrderId, pendingBuyPrice: state.pendingBuyPrice }); } catch (err) { addLog(`MANUAL BUY ERROR: ${err.message}`); await saveStateToDb(); res.status(500).json({ error: err.message }); } });
app.post('/api/admin/panic-sell', requireAdminAuth, async (req, res) => { try { if (!state.inPosition) return res.status(400).json({ error: 'No open position.' }); const price = await fetchLivePrice(); state.lastPrice = price; await executeMarketSell(price, 'MANUAL_PANIC_SELL'); res.json({ message: 'Emergency sell executed', exitPrice: price }); } catch (err) { res.status(500).json({ error: err.message }); } });
app.post('/api/admin/force-clear', requireAdminAuth, async (req, res) => { try { if (!state.inPosition && !state.pendingBuyOrderId) return res.status(400).json({ error: 'No position/order to clear.' }); const price = await fetchLivePrice(); addLog(`FORCE CLEAR at $${price} cancelling maker orders`); await clearStuckPosition(price, 'MANUAL_FORCE_CLEAR'); res.json({ message: 'Force-cleared. Bot FREE.', referencePrice: state.referencePrice, buyTargetPrice: state.buyTargetPrice }); } catch (err) { res.status(500).json({ error: err.message }); } });

app.post('/api/admin/deriv/pause', requireAdminAuth, async (req, res) => { setDerivState({ isRunning: false }); addDerivLog('Deriv PAUSED'); await saveDerivToDb(); res.json({ message: 'Deriv paused' }); });
app.post('/api/admin/deriv/resume', requireAdminAuth, async (req, res) => { setDerivState({ isRunning: true, cooldownUntil: null }); addDerivLog('Deriv RESUMED'); await saveDerivToDb(); res.json({ message: 'Deriv resumed' }); });
app.post('/api/admin/deriv/reset-ref', requireAdminAuth, async (req, res) => { if (deriv.inTrade) return res.status(400).json({ error: 'In Deriv trade - wait' }); setDerivState({ referencePrice: deriv.lastPrice, lastSignal: `Ref reset $${deriv.lastPrice}` }); await saveDerivToDb(); res.json({ message: 'Deriv ref reset', referencePrice: deriv.referencePrice }); });
app.post('/api/admin/deriv/test-price', requireAdminAuth, async (req, res) => { res.json({ message: 'Deriv price via Public WS', price: deriv.lastPrice, connected: deriv.connected, symbol: DERIV_DEFAULTS.SYMBOL, lastPollError: deriv.lastPollError, multiplier: DERIV_DEFAULTS.MULTIPLIER, stake: DERIV_DEFAULTS.STAKE, risk: getDerivRisk(), ema20: deriv.ema20 ?? deriv.ema20Value ?? null, volatilityPct: deriv.volatilityPct ?? null, session: { sessionId: deriv.sessionId, sessionEndsAt: deriv.sessionEndsAt, sessionPnl: deriv.sessionPnl, sessionStoppedReason: deriv.sessionStoppedReason }, dailyPnl: deriv.dailyPnl, dailyStoppedReason: deriv.dailyStoppedReason }); });
app.post('/admin/deriv/set-risk', requireAdminAuth, async (req, res) => { try { const result = setDerivRisk(req.body || {}); if (!result.ok) return res.status(400).json(result); await saveDerivToDb(); return res.json(result); } catch (e) { return res.status(500).json({ ok: false, error: e.message }); } });
app.get('/admin/deriv/risk', requireAdminAuth, async (req, res) => { res.json({ ok: true, risk: getDerivRisk() }); });
app.post('/admin/clear-deriv-daily', requireAdminAuth, async (req, res) => { try { const code = req.body?.code || req.body?.pin || ''; const result = await clearDerivDailyLimit(code); if (!result.ok) return res.status(401).json(result); return res.json(result); } catch (e) { return res.status(500).json({ ok: false, error: e.message }); } });

const PORT = process.env.PORT || 3000;
initDatabase().then(() => console.log('Neon DB connected')).catch((err) => console.error('Database initialization failed:', err.message)).finally(() => {
  app.listen(PORT, async () => {
    addLog(`Server port ${PORT} (${USE_BINANCE_TESTNET ? 'BINANCE_TESTNET' : 'BINANCE_LIVE'}) SOLFDUSD V16.0 DIP -0.35% trailing SELL +0.35% LIMIT_MAKER ZERO FEE poll 5s cooldown 1m NO DAILY LIMIT 24/7 + DERIV V15.0 UNTOUCHED`);
    await syncBinanceTime();
    runTradingCycle();
    setInterval(runTradingCycle, DEFAULTS.POLL_INTERVAL_MS);
    setInterval(syncBinanceTime, 60 * 60 * 1000);
    if (DERIV_TOKEN) { addDerivLog(`V15.0 started unchanged. AppID: ${DERIV_APP_ID || '(missing)'} Account: ${DERIV_ACCOUNT_ID || '(missing)'}`); connectDerivPublic(); }
    else addDerivLog('No DERIV_TOKEN - Deriv disabled.');
  });
});