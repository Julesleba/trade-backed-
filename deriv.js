// ==========================================
// deriv.js - V14.7.1 - BALANCE ERROR FIX ONLY
// SOL LOGIC NOT TOUCHED. DERIV ENTRY/EXIT LOGIC NOT TOUCHED.
// Changes vs V14.7 you pasted:
// 1. derivFetchBalance(): NO MORE silent catch {}. Now logs HTTP status + body, stores deriv.lastBalanceError, returns null WITH reason.
// 2. derivCloseTrade(): PnL from sold_for DIRECTLY (sellData IS sell object). No more sellData?.sell double-unwrap. If sold_for missing, use calcLivePnl, NEVER save balance-diff $0 as real PnL. Wait 4s (was 2s) for balance.
// 3. freshStartOnDeploy(): Wait 4s (was 1s) for balance, log balance error if fetch fails, don't count $0 as PnL.
// 4. proposal_open_contract subscribe: fire-and-forget, no timeout noise.
// Everything else EXACT as V14.7: MULT ONLY x40, Stake $1.00, OTP WS, sell=int, Streak 3, Move 0.5, Stop -$0.25, Trailing 2 falls, Session +$2/-$1, Daily +$5/-$3, Fresh Start close-all + clear.
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }
function maskToken(t) { const s = String(t || ''); if (s.length <= 8) return 'pat_****'; return `pat_****${s.slice(-4)}`; }

export const DERIV_DEFAULTS = {
  SYMBOL: 'R_100',
  STAKE: Math.max(Number(process.env.DERIV_STAKE || 1.00), 1.00),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 40),
  STREAK: 3,
  EMA_PERIOD: 20,
  MIN_MOVE: 0.5,
  POST_TRADE_WAIT_MS: 15000,
  DURATION: 3,
  DURATION_UNIT: 't',
  MAX_CONSEC_LOSSES: 3,
  DAILY_LOSS: 3.00,
  DAILY_PROFIT: 5.00,
  SESSION_LOSS: 1.00,
  SESSION_PROFIT: 2.00,
  STOP_LOSS: 0.25,
  COOLDOWN_MINUTES: 15,
  POLL_MS: Number(process.env.DERIV_POLL_MS || 2000),
};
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
  if (!deriv.inTrade) { deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; }
  derivClosing = false;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Multiplier: x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}

async function freshStartOnDeploy() {
  if (bootFreshDone) return;
  bootFreshDone = true;
  log(`V14.7 FRESH START ON DEPLOY: Closing ALL open trades + clearing everything (even if daily loss was hit) - starting afresh NOW`);
  try {
    const openIds = await derivFetchOpenContractIds();
    log(`V14.7 FRESH START: Found ${openIds.length} open contract(s) in Deriv portfolio: ${openIds.join(', ') || 'none'}`);
    for (const id of openIds) {
      const balBefore = await derivFetchBalance();
      const sold = await derivWsSell(id);
      await new Promise((r) => setTimeout(r, 4000));
      const balAfter = await derivFetchBalance();
      const pnl = (balBefore !== null && balAfter !== null) ? Number((balAfter - balBefore).toFixed(4)) : null;
      log(`V14.7 FRESH START: Closed orphan contract ${id} | Sell ${sold ? 'OK' : 'FAIL/ALREADY CLOSED'} | Bal ${balBefore} -> ${balAfter} | PnL ${pnl !== null ? '$' + pnl : 'UNKNOWN - balance fetch failed: ' + (deriv.lastBalanceError || '?')} (not counted in today's fresh PnL)`);
    }
    if (deriv.inTrade && deriv.currentContractId && !openIds.includes(Number(deriv.currentContractId))) {
      log(`V14.7 FRESH START: Also closing saved inTrade contract ${deriv.currentContractId}`);
      await derivWsSell(deriv.currentContractId);
    }
  } catch (e) { log(`V14.7 FRESH START: Close-all failed (non-fatal, will still clear): ${e.message}`); }
  const prevDaily = deriv.dailyPnl; const prevTrades = deriv.tradesToday;
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null;
  derivClosing = false;
  deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.dailyStoppedReason = null;
  deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null;
  deriv.priceHistory = []; deriv.ema20 = null; deriv.referencePrice = null;
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel; deriv.currentDate = info.dateStr;
  log(`V14.7 FRESH START DONE: Cleared prev Daily PnL $${prevDaily} Trades ${prevTrades} + cooldown + daily/session stops. NOW FRESH: Daily $0 Trades 0 | Session ${deriv.sessionEndsAt} PnL $0 | Ready to trade MULT ONLY x40 Stake $1.00`);
  try { await deps.saveDerivToDb(); } catch {}
}

let derivPublicWs = null; let derivPublicReconnect = null;
export function connectDerivPublic() {
  if (derivPublicWs && (derivPublicWs.readyState === WebSocket.OPEN || derivPublicWs.readyState === WebSocket.CONNECTING)) return;
  log(`Connecting public price WS: ${DERIV_PUBLIC_WS_URL} (no auth, no AppID)`);
  try { derivPublicWs = new WebSocket(DERIV_PUBLIC_WS_URL); } catch (e) { log('Public WS create fail: ' + e.message); schedulePublicReconnect(); return; }
  derivPublicWs.on('open', () => {
    log(`Public WS open - subscribing R_100 ticks ONLY`);
    try { derivPublicWs.send(JSON.stringify({ ticks: 'R_100', subscribe: 1, req_id: 1 })); } catch (e) { log('Subscribe fail: ' + e.message); }
    if (derivPublicWs._keepalive) clearInterval(derivPublicWs._keepalive);
    derivPublicWs._keepalive = setInterval(() => { try { if (derivPublicWs && derivPublicWs.readyState === WebSocket.OPEN) { derivPublicWs.send(JSON.stringify({ ping: 1, req_id: 999 })); try { derivPublicWs.ping(); } catch {} } } catch {} }, 25000);
  });
  derivPublicWs.on('message', async (data) => {
    let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
    if (msg.msg_type === 'tick' && msg.tick) {
      const sym = msg.tick.symbol || msg.echo_req?.ticks || 'R_100'; if (sym !== 'R_100') return;
      const price = Number(msg.tick.quote); if (!Number.isFinite(price) || price <= 0) return;
      deriv.pollCount += 1; deriv.lastPollAt = Date.now(); deriv.lastPollError = null; deriv.connected = true; await onDerivPrice(price);
    }
    if (msg.error) log(`Public WS error: ${msg.error.code} - ${msg.error.message}`);
  });
  derivPublicWs.on('close', (code, reason) => {
    if (derivPublicWs && derivPublicWs._keepalive) { clearInterval(derivPublicWs._keepalive); derivPublicWs._keepalive = null; }
    deriv.connected = false; derivPublicWs = null; log(`Public WS closed code:${code} reason:${String(reason).slice(0, 100)} - reconnect in 10s`); schedulePublicReconnect(10000);
  });
  derivPublicWs.on('error', (err) => { log(`Public WS error: ${err.message}`); });
}
function schedulePublicReconnect(delay = 10000) { if (derivPublicReconnect) return; derivPublicReconnect = setTimeout(() => { derivPublicReconnect = null; derivPublicWs = null; connectDerivPublic(); }, delay); }

function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [data.balance, data.data?.balance, data.data?.amount, data.account?.balance, data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance, data.data?.balance_amount, data.result?.balance];
  for (const c of cand) { const n = Number(c); if (Number.isFinite(n) && n >= 0) return n; }
  if (Array.isArray(data.data)) { for (const a of data.data) { const n = Number(a?.balance); if (Number.isFinite(n)) return n; } }
  if (Array.isArray(data.accounts)) { for (const a of data.accounts) { if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) { const n = Number(a.balance); if (Number.isFinite(n)) return n; } } const n = Number(data.accounts[0]?.balance); if (Number.isFinite(n)) return n; }
  return null;
}
// FIX: Balance errors now LOGGED, not swallowed. Stores deriv.lastBalanceError for dashboard.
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
      if (msg.msg_type === 'proposal_open_contract' && msg.proposal_open_contract) return;
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message}`);
    });
    ws.on('close', (code, reason) => { log(`Trade WS closed AppID=${appIdLabel} code:${code} reason:${String(reason).slice(0, 120)}`); derivTradeWs = null; derivTradeWsAuthorized = false; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error AppID=${appIdLabel}: ${err.message}`); });
  });
}
async function connectDerivTradeWs() {
  try { const { wsUrl, otpToken } = await derivGetTradeWsUrlViaOtp(); return await connectDerivTradeWsViaUrl(wsUrl, String(DERIV_APP_ID), otpToken); }
  catch (otpErr) { log(`OTP FLOW FAILED: ${otpErr.message} | Trying legacy v3 ONCE`); return await connectDerivTradeWsViaUrl(getLegacyTradeWsUrl(DERIV_WS_FALLBACK_APP_ID), DERIV_WS_FALLBACK_APP_ID, null); }
}
async function derivWsProposalBuyMult(contractType, tickPrice) {
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') throw new Error(`MULT ONLY: Invalid ${contractType} - CALL/PUT not allowed`);
  log(`--- WS PROPOSAL->BUY MULT ONLY | Type=${contractType} | R_100 @ ${tickPrice} | NO CALL/PUT fallback ---`);
  await connectDerivTradeWs();
  const stakeForMult = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  const proposalPayload = { proposal: 1, amount: stakeForMult, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', underlying_symbol: DERIV_DEFAULTS.SYMBOL, multiplier: DERIV_DEFAULTS.MULTIPLIER, limit_order: { stop_loss: DERIV_DEFAULTS.STOP_LOSS } };
  log(`WS Proposal SEND: amount=${stakeForMult} contract_type=${contractType} underlying_symbol=${DERIV_DEFAULTS.SYMBOL} multiplier=${DERIV_DEFAULTS.MULTIPLIER} (x40) stop_loss=${DERIV_DEFAULTS.STOP_LOSS}`);
  const proposalRes = await derivTradeWsSend(proposalPayload);
  if (proposalRes.error) throw new Error(`Proposal failed: ${proposalRes.error.code} - ${proposalRes.error.message}`);
  const proposalId = proposalRes.proposal?.id; if (!proposalId) throw new Error(`Proposal failed: no proposal id`);
  log(`WS Proposal OK: ${contractType} id=${proposalId} ask=$${proposalRes.proposal?.ask_price ?? stakeForMult} | Stake $${stakeForMult} x${DERIV_DEFAULTS.MULTIPLIER}`);
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: stakeForMult });
  if (buyRes.error) throw new Error(`Buy failed: ${buyRes.error.code} - ${buyRes.error.message}`);
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId; if (!contractId) throw new Error(`Buy failed: no contract_id`);
  log(`WS Buy OK: Contract ${contractId} (int ${Number(contractId)}) | Type ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} Stake $${stakeForMult} | Proposal ${proposalId} | MULT ONLY x40`);
  // FIX: fire-and-forget, don't await subscribe (it never resolves with req_id, caused timeout noise)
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
    if (sellRes.error) { log(`WS Sell FAIL: ${sellRes.error.code} - ${sellRes.error.message} | Full: ${JSON.stringify(sellRes).slice(0, 300)}`); return null; }
    log(`WS Sell OK: Contract ${intId} | Result: ${JSON.stringify(sellRes.sell || sellRes).slice(0, 300)}`);
    return sellRes.sell || sellRes;
  } catch (e) { log(`WS Sell ATTEMPT FAILED: ${e.message}`); closeTradeWs(`sell attempt failed`); return null; }
}
async function derivFetchOpenContractIds() {
  try {
    await connectDerivTradeWs();
    const res = await derivTradeWsSend({ portfolio: 1 });
    const contracts = res?.portfolio?.contracts || res?.portfolio || [];
    const ids = [];
    if (Array.isArray(contracts)) { for (const c of contracts) { const id = c?.contract_id || c?.id; if (id && Number.isInteger(Number(id))) ids.push(Number(id)); } }
    if (res?.error) log(`Portfolio fetch: ${res.error.code} - ${res.error.message} (will still try saved contract)`);
    return ids;
  } catch (e) { log(`Portfolio fetch failed: ${e.message} - will still try saved contract`); if (deriv.inTrade && deriv.currentContractId) return [Number(deriv.currentContractId)]; return []; }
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
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.ema20 = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) deriv.cooldownUntil = waitUntil;
  log(`Cleared tick history after trade - waiting 15s before scanning again`);
}
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) return;
  if (derivClosing) { log(`Close already in progress for ${deriv.currentType} Contract ${deriv.currentContractId} - ignoring duplicate (${exitReason})`); return; }
  derivClosing = true;
  const contractId = deriv.currentContractId; const contractType = deriv.currentType; const entryPrice = deriv.entryPrice;
  const balanceBefore = await derivFetchBalance();
  log(`Closing ${contractType} Contract ${contractId} (int ${Number(contractId)}) MULT ONLY x40 | Reason ${exitReason} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal before ${balanceBefore} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
  const sellData = await derivWsSell(contractId);
  if (!sellData) {
    // FIX: Sell failed - do NOT count as $0 LOSS, do NOT clear inTrade. Retry once after 5s.
    log(`SELL FAILED for ${contractId} - NOT counting as trade, will retry in 5s, keeping inTrade=true`);
    derivClosing = false;
    setTimeout(async () => { if (deriv.inTrade && deriv.currentContractId === contractId) { await derivCloseTrade(exitReason + '_RETRY', deriv.lastPrice || exitPrice, dbTradeId); } }, 5000);
    return;
  }
  await new Promise((r) => setTimeout(r, 4000));
  const balanceAfter = await derivFetchBalance();
  log(`Close settle MULT ONLY x40: Bal ${balanceBefore} -> ${balanceAfter} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
  // FIX: sellData IS already the sell object. Don't look for .sell inside it.
  let pnl = null;
  const sellObj = sellData || {};
  if (sellObj.sold_for !== undefined && sellObj.sold_for !== null && Number.isFinite(Number(sellObj.sold_for))) {
    pnl = Number((Number(sellObj.sold_for) - Number(deriv.currentStake || DERIV_DEFAULTS.STAKE)).toFixed(4));
    log(`PnL from WS Sell sold_for: sold_for $${sellObj.sold_for} - stake $${deriv.currentStake} = $${pnl}`);
  } else if (sellObj.profit !== undefined && sellObj.profit !== null && Number.isFinite(Number(sellObj.profit))) {
    pnl = Number(Number(sellObj.profit).toFixed(4));
    log(`PnL from WS Sell profit: $${pnl}`);
  } else {
    // NEVER save balance-diff $0 as real PnL. Use live estimate, log balance error.
    pnl = calcLivePnl(exitPrice);
    log(`PnL from live estimate (sell had no sold_for/profit): $${pnl} | SellData: ${JSON.stringify(sellData).slice(0, 300)} | BalErr: ${deriv.lastBalanceError || 'none'}`);
  }
  if (pnl === null || !Number.isFinite(pnl)) pnl = calcLivePnl(exitPrice);
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice);
  log(`${outcome} ${contractType} MULT ONLY x40 ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl} Trades:${deriv.sessionTrades}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit - PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit - PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit - STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit - STOPPED for today`); }
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null;
  derivClosing = false;
  await deps.saveDerivToDb();
}
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) return;
  if (derivClosing) return;
  const livePnl = calcLivePnl(currentPrice); deriv.livePnl = livePnl; if (livePnl > deriv.peakPnl) deriv.peakPnl = livePnl;
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) { log(`STOP LOSS hit: Live PnL $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Entry ${deriv.entryPrice} -> Now ${currentPrice} | Closing ${deriv.currentType} MULT ONLY x40`); await derivCloseTrade('STOP_LOSS_-0.25', currentPrice, deriv._dbTradeId); return; }
  if (livePnl > 0) {
    let isAdverse = false;
    if (deriv.currentType === 'MULTUP') { if (deriv.lastTradePrice !== null && currentPrice < deriv.lastTradePrice) isAdverse = true; }
    else if (deriv.currentType === 'MULTDOWN') { if (deriv.lastTradePrice !== null && currentPrice > deriv.lastTradePrice) isAdverse = true; }
    if (isAdverse) { deriv.adverseCount += 1; log(`Trailing check: Profit $${livePnl} > $0, adverse tick ${deriv.adverseCount}/2 | Price ${deriv.lastTradePrice} -> ${currentPrice}`); }
    else { if (deriv.adverseCount > 0) log(`Trailing check: Favourable tick, adverse reset ${deriv.adverseCount} -> 0 | Live PnL $${livePnl}`); deriv.adverseCount = 0; }
    if (deriv.adverseCount >= 2) { log(`TRAILING EXIT: Profit $${livePnl} > $0 + 2 adverse ticks -> Closing ${deriv.currentType} | MULT ONLY x40`); await derivCloseTrade('TRAILING_2_FALLS_IN_PROFIT', currentPrice, deriv._dbTradeId); return; }
  } else { deriv.adverseCount = 0; }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) return;
  if (derivClosing) return;
  if (contractType !== 'MULTUP' && contractType !== 'MULTDOWN') { log(`MULT ONLY REJECT: ${contractType} - CALL/PUT not allowed. Skipping.`); return; }
  deriv.inTrade = true; deriv.currentType = contractType; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = Date.now(); deriv.tradeReason = contractType; deriv.tradeMode = 'MULT_WS';
  deriv.currentStake = Math.max(Number(DERIV_DEFAULTS.STAKE), 1.00);
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    const label = contractType === 'MULTUP' ? 'BUY UP (MULTUP x40) MULT ONLY' : 'BUY DOWN (MULTDOWN x40) MULT ONLY';
    log(`${label} | Stake $${deriv.currentStake} | Multiplier x${DERIV_DEFAULTS.MULTIPLIER} | R_100 @ ${tickPrice} | Stop -$${DERIV_DEFAULTS.STOP_LOSS} | Trailing 2 falls | OTP WS Proposal->Buy MULT ONLY x40 | Bal before: ${balanceBefore ?? 'unknown'} ${deriv.lastBalanceError ? '| BalErr: ' + deriv.lastBalanceError : ''}`);
    const bought = await derivWsProposalBuyMult(contractType, tickPrice);
    deriv.entryPrice = tickPrice; deriv.lastTradePrice = tickPrice; deriv.currentContractId = bought.contractId; deriv.tradeMode = 'MULT_WS'; deriv.currentStake = bought.stake || deriv.currentStake;
    deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
    const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: DERIV_DEFAULTS.SYMBOL, type: contractType, stake: deriv.currentStake, entryPrice: tickPrice, exitPrice: tickPrice, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
    deriv._dbTradeId = dbTradeId;
    log(`Bought ${contractType} Contract ${deriv.currentContractId} (int) via OTP WS Proposal->Buy Proposal=${bought.proposalId} MULT ONLY x40 Stake $${deriv.currentStake} | Entry ${tickPrice} | Monitoring: Stop -$0.25, Trailing 2 falls`);
    await deps.saveDerivToDb();
  } catch (e) {
    log(`Trade fail MULT ONLY x40 - NO FALLBACK: ${e.message} | Will wait for next signal.`);
    deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeMode = null; deriv.cooldownUntil = Date.now() + 30 * 1000;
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
  if (totalMove < DERIV_DEFAULTS.MIN_MOVE) { deriv.lastSignal = `Streak ${allUp ? 'UP' : 'DOWN'} x3 but move ${totalMove.toFixed(2)} < ${DERIV_DEFAULTS.MIN_MOVE} - WAIT (flat)`; return; }
  if (allUp) { deriv.lastSignal = `REVERSAL STREAK UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY DOWN (MULTDOWN x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY Stake $1.00)`; await derivPlaceTrade('MULTDOWN', price); }
  else if (allDown) { deriv.lastSignal = `REVERSAL STREAK DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY UP (MULTUP x${DERIV_DEFAULTS.MULTIPLIER} MULT ONLY Stake $1.00)`; await derivPlaceTrade('MULTUP', price); }
}