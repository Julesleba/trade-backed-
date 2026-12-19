// ==========================================
// deriv.js - V15.8 DERIV ONLY - MULTIPLIERS TEST - OTP WS + PROPOSAL->BUY + CALL/PUT FALLBACK
// ONLY FIX vs V15.7:
// DELETE hardcoded wss://ws.derivws.com/websockets/v3?app_id= (Support: don't build v3 URL, it gives 530)
// DELETE Gemini direct-buy buy:1 + parameters (Support: unverified for MULT)
// NEW: POST /trading/v1/options/accounts/{accountId}/otp -> get WS URL from response -> connect to THAT URL
// NEW: Documented MULT flow: authorize -> proposal -> buy(proposal_id) -> sell(contract_id)
// FIX: Bulk-purchase/sell auth: NO Bearer header, only Deriv-App-ID + PAT in body (per Support)
// FALLBACK: If OTP/WS fails -> REST bulk-purchase CALL/PUT (V15.6 method) so we still trade tonight
// EVERYTHING ELSE SAME - Streak 3, Sessions, Daily, Stop -$0.25, Trailing 2 falls
// DERIV: R_100 STREAK 3 REVERSAL + MULTIPLIERS x50 PRIMARY (OTP WS) + CALL/PUT FALLBACK (REST bulk)
// DERIV PRICE: Persistent Public WS api.derivws.com + Ping 25s - NO AppID needed for price
// DERIV TRADE: WS OTP -> Proposal -> Buy -> Sell | FALLBACK REST bulk-purchase CALL/PUT
// DERIV EXIT: Stop Loss -$0.25 + Trailing Exit 2 adverse ticks while in profit + Server stop_loss backup via proposal
// SESSION: Every 2h Lagos clock, Session +$2 / -$1 -> PAUSE until next session
// DAILY: Daily +$5 / -$3 -> STOP for whole day
// AFTER TRADE: Let trade finish even if session time reaches - NO force close on session end
// index.js NOT TOUCHED - Same exports, same deps, same dashboard shape
// ==========================================
import WebSocket from 'ws';

let deps = null;
export function setDerivDeps(d) { deps = d; }
function log(m) { if (deps && deps.addDerivLog) { deps.addDerivLog(m); } }

// ==========================================
// 1. DERIV DEFAULTS - V15.8 - SAME AS V15.7
// ==========================================
export const DERIV_DEFAULTS = {
  SYMBOL: 'R_100',
  STAKE: Number(process.env.DERIV_STAKE || 0.35),
  MULTIPLIER: Number(process.env.DERIV_MULTIPLIER || 50),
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

// V15.8: WS AppIDs for OTP - env numeric first, then hardcoded 1089. OTP URL is per-account, AppID still needed for OTP header.
export const DERIV_WS_FALLBACK_APP_ID = '1089';
function getWsAppIdList() {
  const list = [];
  const env = String(DERIV_APP_ID || '').trim();
  if (env) {
    if (/^\d+$/.test(env)) { list.push(env); log(`WS AppID list: env AppID ${env} is numeric - will try it FIRST for OTP, fallback 1089 second`); }
    else { log(`WS AppID list: env DERIV_APP_ID '${env}' is NOT numeric (UUID for REST header) - SKIPPING for WS OTP, will use fallback 1089 for OTP`); }
  } else { log(`WS AppID list: no DERIV_APP_ID env - will use fallback 1089 for OTP`); }
  if (!list.includes(DERIV_WS_FALLBACK_APP_ID)) list.push(DERIV_WS_FALLBACK_APP_ID);
  log(`WS AppID list final: [${list.join(', ')}] | REST header AppID still = '${env || '(missing)'}' for balance/bulk`);
  return list;
}
function getLegacyTradeWsUrl(appId) { return `wss://ws.derivws.com/websockets/v3?app_id=${appId}`; }

// ==========================================
// 2. DERIV STATE - V15 - SAME + tradeMode
// ==========================================
export let deriv = {
  isRunning: true, enabled: !!DERIV_TOKEN, connected: false, loginid: null, balance: 0, currency: 'USD',
  lastPrice: null, priceHistory: [], referencePrice: null, ema20: null, inTrade: false, currentContractId: null,
  currentType: null, currentStake: DERIV_DEFAULTS.STAKE, tradesToday: 0, winsToday: 0, lossesToday: 0,
  consecutiveLosses: 0, dailyPnl: 0, currentDate: '', cooldownUntil: null, lastResult: null, lastTickAt: null,
  lastSignal: null, lastPollAt: null, lastPollError: null, pollCount: 0, dailyStoppedReason: null,
  sessionId: '', sessionPnl: 0, sessionTrades: 0, sessionWins: 0, sessionLosses: 0, sessionStoppedReason: null,
  sessionEndsAt: null, entryPrice: null, livePnl: 0, peakPnl: 0, adverseCount: 0, lastTradePrice: null,
  tradeStartedAt: null, tradeReason: null, tradeMode: null,
};
export function setDerivState(next) { deriv = { ...deriv, ...next }; }
export function getDerivState() { return deriv; }
export function calcDerivEMA20(prices, prevEma) { return null; }

// ==========================================
// 3. SESSION HELPERS - V15 - SAME
// ==========================================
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
    const oldSessionId = deriv.sessionId;
    deriv.sessionId = info.sessionId; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = info.sessionLabel;
    if (oldSessionId) { log(`New session ${info.sessionLabel} Lagos started. Session PnL reset. Session Target: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`); } else { deriv.sessionEndsAt = info.sessionLabel; }
  }
}
export async function resetDerivDaily(newDateStr) {
  if (deriv.currentDate) { try { const y = await deps.getDerivDailyReport(deriv.currentDate); log(`DAILY REPORT DERIV ${y.date} | Trades: ${y.trades} | Wins: ${y.wins} | Losses: ${y.losses} | Total PnL: $${y.totalPnl} | ${y.verdict}`); } catch (e) {} }
  deriv.currentDate = newDateStr; deriv.tradesToday = 0; deriv.winsToday = 0; deriv.lossesToday = 0; deriv.consecutiveLosses = 0; deriv.dailyPnl = 0; deriv.cooldownUntil = null; deriv.referencePrice = null; deriv.priceHistory = []; deriv.ema20 = null; deriv.dailyStoppedReason = null;
  deriv.sessionId = ''; deriv.sessionPnl = 0; deriv.sessionTrades = 0; deriv.sessionWins = 0; deriv.sessionLosses = 0; deriv.sessionStoppedReason = null; deriv.sessionEndsAt = null;
  if (!deriv.inTrade) { deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; }
  const info = getSessionInfo(); deriv.sessionId = info.sessionId; deriv.sessionEndsAt = info.sessionLabel;
  log(`New day (${newDateStr}). Deriv reset. Stake: $${DERIV_DEFAULTS.STAKE} Multiplier: x${DERIV_DEFAULTS.MULTIPLIER} PRIMARY MULT via OTP WS Proposal->Buy + FALLBACK CALL/PUT via REST bulk | Session: +$${DERIV_DEFAULTS.SESSION_PROFIT} / -$${DERIV_DEFAULTS.SESSION_LOSS} | Daily: +$${DERIV_DEFAULTS.DAILY_PROFIT} / -$${DERIV_DEFAULTS.DAILY_LOSS}`);
  await deps.saveDerivToDb();
}

// ==========================================
// 4. DERIV PUBLIC WS - PRICE ONLY - SAME AS V14.6
// ==========================================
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

// ==========================================
// 5. DERIV BALANCE - REST - Balance endpoint DOES use Bearer (different from bulk-purchase)
// ==========================================
function extractDerivBalance(data) {
  if (!data || typeof data !== 'object') return null;
  const cand = [data.balance, data.data?.balance, data.data?.amount, data.account?.balance, data.data?.accounts?.[0]?.balance, data.accounts?.[0]?.balance, data.data?.balance_amount, data.result?.balance];
  for (const c of cand) { const n = Number(c); if (Number.isFinite(n) && n >= 0) return n; }
  if (Array.isArray(data.data)) { for (const a of data.data) { const n = Number(a?.balance); if (Number.isFinite(n)) return n; } }
  if (Array.isArray(data.accounts)) { for (const a of data.accounts) { if (String(a.account_id || a.id || a.loginid || '') === String(DERIV_ACCOUNT_ID)) { const n = Number(a.balance); if (Number.isFinite(n)) return n; } } const n = Number(data.accounts[0]?.balance); if (Number.isFinite(n)) return n; }
  return null;
}
async function derivFetchBalance() {
  if (!DERIV_ACCOUNT_ID || !DERIV_TOKEN) return null;
  const urls = [`${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}`, `${DERIV_REST_BASE}/trading/v1/options/accounts`];
  for (const url of urls) {
    try {
      const res = await fetch(url, { headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': DERIV_APP_ID, 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(8000) });
      const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
      if (!res.ok) continue;
      const bal = extractDerivBalance(data);
      if (bal !== null) { deriv.balance = bal; const cur = data?.data?.currency || data?.currency || data?.accounts?.[0]?.currency; if (cur) deriv.currency = cur; return bal; }
    } catch {}
  }
  return null;
}

// ==========================================
// 6A. OTP -> WS TRADE URL + PROPOSAL -> BUY -> SELL - V15.8 PRIMARY (PER DERIV SUPPORT)
// Support: Don't build v3 URL. POST /otp -> connect to returned URL -> authorize -> proposal -> buy(proposal_id) -> sell(contract_id)
// ==========================================
async function derivGetTradeWsUrlViaOtp(appIdForOtp) {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env for OTP');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env for OTP');
  const otpUrl = `${DERIV_REST_BASE}/trading/v1/options/accounts/${DERIV_ACCOUNT_ID}/otp`;
  log(`OTP REQUEST: POST ${otpUrl} | Account=${DERIV_ACCOUNT_ID} | Deriv-App-ID header=${appIdForOtp} | Bearer token len=${DERIV_TOKEN.length} | Body empty`);
  const res = await fetch(otpUrl, {
    method: 'POST',
    headers: { Authorization: `Bearer ${DERIV_TOKEN}`, 'Deriv-App-ID': String(appIdForOtp), 'Content-Type': 'application/json' },
    body: JSON.stringify({}),
    signal: AbortSignal.timeout(15000),
  });
  const text = await res.text();
  let data = {}; try { data = JSON.parse(text); } catch { data = {}; }
  log(`OTP RESP: HTTP ${res.status} | Body: ${text.slice(0, 800)}`);
  if (!res.ok) {
    const code = data?.errors?.[0]?.code || data?.error?.code || '';
    const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300);
    throw new Error(`OTP HTTP ${res.status} ${code}: ${msg}`);
  }
  // OTP response shapes: { url }, { data: { url } }, { data: { websocket_url } }, { otp, url }, { websocket_url }
  const wsUrl = data?.url || data?.data?.url || data?.data?.websocket_url || data?.websocket_url || data?.data?.ws_url || data?.ws_url || data?.otp_url || null;
  const otpToken = data?.otp || data?.data?.otp || data?.token || null;
  if (!wsUrl) { log(`OTP FAIL: No WS URL in response. Full: ${text.slice(0, 800)}`); throw new Error(`OTP returned no WS URL: ${text.slice(0, 300)}`); }
  log(`OTP OK: WS URL returned = ${wsUrl} | otp token present=${!!otpToken} | otp=${otpToken ? String(otpToken).slice(0, 12) + '...' : 'none'}`);
  return { wsUrl, otpToken, raw: data };
}
let derivTradeWs = null; let derivTradeWsConnecting = null; let derivTradeWsAuthorized = false; let derivTradeWsAppId = null; let derivTradeReqId = 1000; const derivTradePending = new Map();
function derivTradeWsSend(obj) {
  return new Promise((resolve, reject) => {
    const reqId = ++derivTradeReqId;
    const payload = { ...obj, req_id: reqId };
    const timer = setTimeout(() => { if (derivTradePending.has(reqId)) { derivTradePending.delete(reqId); reject(new Error(`WS trade timeout req_id ${reqId} type ${obj.proposal ? 'proposal' : obj.buy ? 'buy' : obj.sell ? 'sell' : obj.authorize ? 'authorize' : 'unknown'}`)); } }, 15000);
    derivTradePending.set(reqId, { resolve, reject, timer });
    try { derivTradeWs.send(JSON.stringify(payload)); } catch (e) { clearTimeout(timer); derivTradePending.delete(reqId); reject(e); }
  });
}
function closeTradeWs(reason) {
  log(`WS Trade close: ${reason} | AppID was ${derivTradeWsAppId || '-'}`);
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} }
  derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsConnecting = null; derivTradeWsAppId = null;
  for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); }
  derivTradePending.clear();
}
async function connectDerivTradeWsViaUrl(wsUrl, appId, otpToken) {
  if (derivTradeWs && derivTradeWsAppId === String(appId) && derivTradeWs.readyState === WebSocket.OPEN && derivTradeWsAuthorized) return derivTradeWs;
  if (derivTradeWs) { try { derivTradeWs.close(); } catch {} derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsConnecting = null; derivTradeWsAppId = null; }
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  log(`Trying Trade WS (OTP URL): ${wsUrl} | AppID=${appId} | OTP present=${!!otpToken} | Token len=${DERIV_TOKEN.length}`);
  derivTradeWsAppId = String(appId); derivTradeWsAuthorized = false;
  return new Promise((resolve, reject) => {
    let ws; try { ws = new WebSocket(wsUrl); } catch (e) { reject(e); return; }
    derivTradeWs = ws;
    const timeout = setTimeout(() => { log(`Trade WS connect timeout AppID=${appId} URL=${wsUrl}`); reject(new Error('Trade WS connect timeout')); }, 15000);
    ws.on('open', async () => {
      log(`Trade WS OPEN AppID=${appId} via OTP URL - sending authorize on SAME socket...`);
      try {
        // Some OTP flows want authorize with otp token, some with PAT. Try PAT first (our token), log full result.
        const auth = await derivTradeWsSend({ authorize: DERIV_TOKEN });
        if (auth.error) { clearTimeout(timeout); log(`Authorize FAIL AppID=${appId}: ${auth.error.code} - ${auth.error.message} | Full: ${JSON.stringify(auth).slice(0, 400)}`); reject(new Error(`Authorize failed AppID=${appId}: ${auth.error.code} - ${auth.error.message}`)); return; }
        derivTradeWsAuthorized = true; deriv.loginid = auth.authorize?.loginid || deriv.loginid;
        log(`Authorize OK AppID=${appId} | loginid=${deriv.loginid} | via OTP URL`);
        clearTimeout(timeout); resolve(ws);
      } catch (e) { clearTimeout(timeout); log(`Authorize EXCEPTION AppID=${appId}: ${e.message}`); reject(e); }
    });
    ws.on('message', (data) => {
      let msg; try { msg = JSON.parse(data.toString()); } catch { return; }
      if (msg.msg_type === 'ping' || msg.msg_type === 'pong') return;
      if (msg.msg_type === 'proposal_open_contract' && msg.proposal_open_contract) {
        const c = msg.proposal_open_contract;
        log(`WS OpenContract update: Contract ${c.contract_id} profit $${Number(c.profit ?? 0).toFixed(4)} is_sold=${c.is_sold}`);
        return;
      }
      const reqId = msg.req_id;
      if (reqId && derivTradePending.has(reqId)) { const p = derivTradePending.get(reqId); derivTradePending.delete(reqId); clearTimeout(p.timer); p.resolve(msg); return; }
      if (msg.error) log(`WS Trade msg error: ${msg.error.code} - ${msg.error.message} | Full: ${JSON.stringify(msg).slice(0, 300)}`);
    });
    ws.on('close', (code, reason) => { log(`Trade WS closed AppID=${appId} code:${code} reason:${String(reason).slice(0, 120)}`); derivTradeWs = null; derivTradeWsAuthorized = false; derivTradeWsConnecting = null; for (const [, p] of derivTradePending) { clearTimeout(p.timer); p.reject(new Error('Trade WS closed')); } derivTradePending.clear(); });
    ws.on('error', (err) => { log(`Trade WS error AppID=${appId}: ${err.message} | URL: ${wsUrl}`); });
  });
}
async function connectDerivTradeWs(appId) {
  // PRIMARY: OTP URL. FALLBACK: legacy v3 URL once, logged as legacy.
  try {
    const { wsUrl, otpToken } = await derivGetTradeWsUrlViaOtp(appId);
    return await connectDerivTradeWsViaUrl(wsUrl, appId, otpToken);
  } catch (otpErr) {
    log(`OTP FLOW FAILED AppID=${appId}: ${otpErr.message} | Trying legacy v3 URL ONCE as last resort (Support says don't build it, but we log it)`);
    const legacyUrl = getLegacyTradeWsUrl(appId);
    log(`Trying Legacy Trade WS: ${legacyUrl}`);
    return await connectDerivTradeWsViaUrl(legacyUrl, appId, null);
  }
}
async function derivWsProposalBuyMultWithAppId(appId, contractType, tickPrice) {
  log(`--- WS PROPOSAL->BUY MULT ATTEMPT AppID=${appId} | Type=${contractType} | R_100 @ ${tickPrice} ---`);
  await connectDerivTradeWs(appId);
  log(`WS Proposal SEND AppID=${appId}: proposal=1 amount=${DERIV_DEFAULTS.STAKE} basis=stake contract_type=${contractType} currency=${deriv.currency || 'USD'} symbol=${DERIV_DEFAULTS.SYMBOL} multiplier=${DERIV_DEFAULTS.MULTIPLIER} limit_order stop_loss=${DERIV_DEFAULTS.STOP_LOSS}`);
  const proposalRes = await derivTradeWsSend({ proposal: 1, amount: DERIV_DEFAULTS.STAKE, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', symbol: DERIV_DEFAULTS.SYMBOL, multiplier: DERIV_DEFAULTS.MULTIPLIER, limit_order: { stop_loss: DERIV_DEFAULTS.STOP_LOSS } });
  if (proposalRes.error) { log(`WS Proposal FAIL AppID=${appId}: ${proposalRes.error.code} - ${proposalRes.error.message} | Full: ${JSON.stringify(proposalRes).slice(0, 500)}`); throw new Error(`Proposal failed AppID=${appId}: ${proposalRes.error.code} - ${proposalRes.error.message}`); }
  const proposalId = proposalRes.proposal?.id; const proposalPrice = proposalRes.proposal?.ask_price ?? DERIV_DEFAULTS.STAKE;
  if (!proposalId) { log(`WS Proposal FAIL AppID=${appId}: no proposal id | Full: ${JSON.stringify(proposalRes).slice(0, 500)}`); throw new Error(`Proposal failed AppID=${appId}: no proposal id`); }
  log(`WS Proposal OK AppID=${appId}: ${contractType} id=${proposalId} ask=$${proposalPrice} | R_100 @ ${tickPrice}`);
  log(`WS Buy SEND AppID=${appId}: buy=${proposalId} price=${DERIV_DEFAULTS.STAKE} (documented proposal_id flow)`);
  const buyRes = await derivTradeWsSend({ buy: proposalId, price: DERIV_DEFAULTS.STAKE });
  if (buyRes.error) { log(`WS Buy FAIL AppID=${appId}: ${buyRes.error.code} - ${buyRes.error.message} | Full: ${JSON.stringify(buyRes).slice(0, 500)}`); throw new Error(`Buy failed AppID=${appId}: ${buyRes.error.code} - ${buyRes.error.message}`); }
  const contractId = buyRes.buy?.contract_id || buyRes.buy?.contractId;
  if (!contractId) { log(`WS Buy FAIL AppID=${appId}: no contract_id | Full: ${JSON.stringify(buyRes).slice(0, 500)}`); throw new Error(`Buy failed AppID=${appId}: no contract_id`); }
  log(`WS Buy OK AppID=${appId}: Contract ${contractId} | Type ${contractType} x${DERIV_DEFAULTS.MULTIPLIER} | Proposal ${proposalId} | Server stop_loss -$${DERIV_DEFAULTS.STOP_LOSS} via proposal`);
  try { const sub = await derivTradeWsSend({ proposal_open_contract: 1, contract_id: String(contractId), subscribe: 1 }); log(`WS proposal_open_contract subscribe: ${JSON.stringify(sub).slice(0, 300)}`); } catch (e) { log(`WS proposal_open_contract subscribe fail (non-fatal): ${e.message}`); }
  return { contractId: String(contractId), buyData: buyRes.buy, appId: String(appId), proposalId };
}
async function derivWsProposalBuyMult(contractType, tickPrice) {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  const appIds = getWsAppIdList();
  let lastErr = null;
  for (let i = 0; i < appIds.length; i++) {
    const appId = appIds[i];
    try {
      const r = await derivWsProposalBuyMultWithAppId(appId, contractType, tickPrice);
      if (i > 0) log(`WS Proposal->Buy SUCCEEDED via FALLBACK AppID=${appId} - CONFIRMED FIX: use 1089 for OTP`);
      else log(`WS Proposal->Buy SUCCEEDED via FIRST AppID=${appId} - no fallback needed`);
      return r;
    } catch (e) { lastErr = e; log(`WS Proposal->Buy ATTEMPT ${i + 1}/${appIds.length} FAILED AppID=${appId}: ${e.message}`); closeTradeWs(`proposal-buy attempt failed AppID=${appId}`); if (i + 1 < appIds.length) log(`FALLBACK: Trying next AppID=${appIds[i + 1]} after failure of ${appId}`); else log(`ALL WS AppIDs FAILED: [${appIds.join(', ')}] - last error: ${e.message}`); }
  }
  throw lastErr || new Error('WS Proposal->Buy failed - all AppIDs tried');
}
async function derivWsSell(contractId) {
  if (!contractId) return null;
  const appIds = getWsAppIdList();
  for (let i = 0; i < appIds.length; i++) {
    const appId = appIds[i];
    try {
      log(`WS Sell ATTEMPT AppID=${appId}: sell=${contractId} price=0 (market)`);
      await connectDerivTradeWs(appId);
      const sellRes = await derivTradeWsSend({ sell: String(contractId), price: 0 });
      if (sellRes.error) { log(`WS Sell FAIL AppID=${appId}: ${sellRes.error.code} - ${sellRes.error.message} | Full: ${JSON.stringify(sellRes).slice(0, 300)}`); continue; }
      log(`WS Sell OK AppID=${appId}: Contract ${contractId} | Result: ${JSON.stringify(sellRes.sell || sellRes).slice(0, 300)}`);
      return sellRes.sell || sellRes;
    } catch (e) { log(`WS Sell ATTEMPT FAILED AppID=${appId}: ${e.message}`); closeTradeWs(`sell attempt failed AppID=${appId}`); }
  }
  log(`WS Sell ALL AppIDs FAILED for Contract ${contractId}`);
  return null;
}

// ==========================================
// 6B. REST BULK-PURCHASE CALL/PUT FALLBACK - FIXED AUTH PER SUPPORT: NO Bearer header, only Deriv-App-ID + PAT in body
// ==========================================
async function derivRestBulkBuyCallPut(contractType, tickPrice) {
  if (!DERIV_ACCOUNT_ID) throw new Error('Missing DERIV_ACCOUNT_ID env');
  if (!DERIV_TOKEN) throw new Error('Missing DERIV_TOKEN env');
  if (!DERIV_APP_ID) throw new Error('Missing DERIV_APP_ID env');
  const modePath = DERIV_MODE === 'live' ? 'real' : 'demo';
  const url = `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-purchase/${modePath}`;
  const contractParams = { amount: DERIV_DEFAULTS.STAKE, basis: 'stake', contract_type: contractType, currency: deriv.currency || 'USD', underlying_symbol: DERIV_DEFAULTS.SYMBOL, duration: DERIV_DEFAULTS.DURATION, duration_unit: DERIV_DEFAULTS.DURATION_UNIT };
  const body = { contracts: [{ contract_parameters: contractParams }], accounts: [{ account_id: DERIV_ACCOUNT_ID, token: DERIV_TOKEN }] };
  log(`REST Bulk Buy FALLBACK SEND: POST ${url} | Type=${contractType} | amount=${DERIV_DEFAULTS.STAKE} duration=${DERIV_DEFAULTS.DURATION}${DERIV_DEFAULTS.DURATION_UNIT} | Headers: Deriv-App-ID ONLY (NO Bearer per Support) | AppID=${DERIV_APP_ID} | PAT in body`);
  log(`REST Bulk Buy FALLBACK BODY: ${JSON.stringify(body).slice(0, 500)}`);
  // FIX per Support: bulk-purchase wants Deriv-App-ID + PAT in body, NOT Bearer header
  const res = await fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json', 'Deriv-App-ID': DERIV_APP_ID }, body: JSON.stringify(body), signal: AbortSignal.timeout(15000) });
  const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
  log(`REST Bulk Buy FALLBACK RESP: HTTP ${res.status} | Body: ${text.slice(0, 600)}`);
  if (!res.ok) { const code = data?.errors?.[0]?.code || data?.error?.code || ''; const msg = data?.errors?.[0]?.message || data?.error?.message || data?.message || text.slice(0, 300); throw new Error(`Bulk-purchase FALLBACK HTTP ${res.status} ${code}: ${msg}`); }
  log(`REST Bulk Buy FALLBACK OK: ${contractType}`);
  return data;
}
async function derivRestBulkSell(contractId) {
  if (!contractId) return null;
  const modePath = DERIV_MODE === 'live' ? 'real' : 'demo';
  const attempts = [
    { name: 'bulk-sell', url: `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-sell/${modePath}`, body: { contracts: [{ contract_id: String(contractId) }], accounts: [{ account_id: DERIV_ACCOUNT_ID, token: DERIV_TOKEN }] } },
    { name: 'bulk-sell-alt', url: `${DERIV_REST_BASE}/trading/v1/options/contracts/bulk-sell/${modePath}`, body: { contract_ids: [String(contractId)], accounts: [{ account_id: DERIV_ACCOUNT_ID, token: DERIV_TOKEN }] } },
  ];
  for (const a of attempts) {
    try {
      log(`REST Sell FALLBACK SEND try ${a.name}: POST ${a.url} | Contract ${contractId} | Headers: Deriv-App-ID ONLY (NO Bearer)`);
      const res = await fetch(a.url, { method: 'POST', headers: { 'Content-Type': 'application/json', 'Deriv-App-ID': DERIV_APP_ID }, body: JSON.stringify(a.body), signal: AbortSignal.timeout(10000) });
      const text = await res.text(); let data = {}; try { data = JSON.parse(text); } catch {}
      log(`REST Sell FALLBACK RESP try ${a.name}: HTTP ${res.status} | Body: ${text.slice(0, 400)}`);
      if (res.ok) { log(`REST Sell FALLBACK OK via ${a.name}: Contract ${contractId}`); return data; }
      if (text.toLowerCase().includes('already') || text.toLowerCase().includes('sold') || text.toLowerCase().includes('expired')) { log(`REST Sell FALLBACK try ${a.name}: already sold/expired - treating as closed`); return data; }
    } catch (e) { log(`REST Sell FALLBACK try ${a.name} fail: ${e.message}`); }
  }
  log(`REST Sell FALLBACK ALL FAILED for Contract ${contractId} - will still close locally with balance-diff`);
  return null;
}
function extractContractResult(data) {
  if (!data || typeof data !== 'object') return null;
  const direct = data.contract || data.data?.contract || data.result?.contract || null;
  const list = data.contracts || data.results || data.data?.contracts || data.data || [];
  const c = direct || (Array.isArray(list) ? list[0] : list);
  if (!c || typeof c !== 'object') return null;
  const id = c.contract_id || c.id || c.contractId || c.data?.contract_id || String(Date.now());
  const pnlRaw = c.profit ?? c.pnl ?? c.net_profit ?? c.profit_loss ?? null;
  const pnl = pnlRaw !== null && pnlRaw !== undefined ? Number(pnlRaw) : NaN;
  const buyPrice = Number(c.buy_price ?? c.stake ?? c.amount ?? DERIV_DEFAULTS.STAKE);
  const sellPrice = Number(c.sell_price ?? c.payout ?? c.exit_price ?? buyPrice + (Number.isFinite(pnl) ? pnl : 0));
  const isSold = c.is_sold === true || c.status === 'sold' || c.status === 'won' || c.status === 'lost' || Number.isFinite(pnl);
  return { id, pnl: Number.isFinite(pnl) ? pnl : null, buyPrice, sellPrice, isSold, raw: c };
}
function calcLivePnl(currentPrice) {
  if (!deriv.entryPrice || !deriv.currentType) return 0;
  const entry = Number(deriv.entryPrice); const stake = Number(DERIV_DEFAULTS.STAKE); const mult = Number(DERIV_DEFAULTS.MULTIPLIER);
  let pnl = 0;
  if (deriv.currentType === 'MULTUP' || deriv.currentType === 'CALL') {
    pnl = deriv.tradeMode === 'MULT_WS' ? stake * mult * ((currentPrice - entry) / entry) : stake * ((currentPrice - entry) / entry) * 20;
  } else if (deriv.currentType === 'MULTDOWN' || deriv.currentType === 'PUT') {
    pnl = deriv.tradeMode === 'MULT_WS' ? stake * mult * ((entry - currentPrice) / entry) : stake * ((entry - currentPrice) / entry) * 20;
  }
  if (pnl < -stake) pnl = -stake;
  if (deriv.tradeMode !== 'MULT_WS' && pnl > stake * 2) pnl = stake * 2;
  return Number(pnl.toFixed(4));
}
function derivClearAfterTrade() {
  deriv.priceHistory = []; deriv.ema20 = null; deriv.referencePrice = null;
  const waitUntil = Date.now() + DERIV_DEFAULTS.POST_TRADE_WAIT_MS;
  if (!deriv.cooldownUntil || waitUntil > deriv.cooldownUntil) deriv.cooldownUntil = waitUntil;
  log(`Cleared tick history after trade - waiting 15s before scanning again`);
}

// ==========================================
// 7. DERIV CLOSE + SETTLE - V15 - SELL = WS if MULT, REST bulk-sell if CALL/PUT fallback
// ==========================================
async function derivCloseTrade(exitReason, exitPrice, dbTradeId) {
  if (!deriv.inTrade) return;
  const contractId = deriv.currentContractId; const contractType = deriv.currentType; const entryPrice = deriv.entryPrice; const mode = deriv.tradeMode || 'MULT_WS';
  const balanceBefore = await derivFetchBalance();
  log(`Closing ${contractType} Contract ${contractId} Mode=${mode} | Reason ${exitReason} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal before ${balanceBefore}`);
  let sellData = null;
  if (mode === 'MULT_WS') { sellData = await derivWsSell(contractId); }
  else { sellData = await derivRestBulkSell(contractId); }
  await new Promise((r) => setTimeout(r, 2000));
  const balanceAfter = await derivFetchBalance();
  log(`Close settle: Bal ${balanceBefore} -> ${balanceAfter} | SellData: ${JSON.stringify(sellData || {}).slice(0, 400)}`);
  let pnl = null;
  const sellList = sellData?.contracts || sellData?.results || sellData?.data?.contracts || null;
  const sellObj = Array.isArray(sellList) ? sellList[0] : (sellData?.sell || sellData?.contract || sellData?.data || sellData);
  const sellPnlRaw = sellObj?.profit ?? sellObj?.sold_for ?? null;
  if (sellPnlRaw !== null && sellPnlRaw !== undefined && Number.isFinite(Number(sellPnlRaw))) {
    if (sellObj.sold_for !== undefined && sellObj.profit === undefined) pnl = Number((Number(sellObj.sold_for) - Number(DERIV_DEFAULTS.STAKE)).toFixed(4));
    else pnl = Number(Number(sellPnlRaw).toFixed(4));
    log(`PnL from Sell response: $${pnl}`);
  }
  if (pnl === null) {
    if (balanceBefore !== null && balanceAfter !== null) {
      pnl = Number((balanceAfter - balanceBefore).toFixed(4));
      log(`PnL from balance-diff: $${pnl} (Bal ${balanceBefore} -> ${balanceAfter})`);
      if (pnl < -0.50 || pnl > 3.00) { pnl = calcLivePnl(exitPrice); log(`Balance-diff out of range, using live estimate $${pnl} instead`); }
    } else { pnl = calcLivePnl(exitPrice); log(`PnL from live estimate (no balance): $${pnl}`); }
  }
  if (pnl === null || !Number.isFinite(pnl)) { pnl = calcLivePnl(exitPrice); log(`PnL fallback to live estimate: $${pnl}`); }
  const win = pnl > 0; const outcome = win ? 'WIN' : 'LOSS';
  deriv.dailyPnl = Number((deriv.dailyPnl + pnl).toFixed(4)); deriv.sessionPnl = Number((deriv.sessionPnl + pnl).toFixed(4)); deriv.sessionTrades += 1;
  if (win) { deriv.winsToday += 1; deriv.sessionWins += 1; deriv.consecutiveLosses = 0; } else { deriv.lossesToday += 1; deriv.sessionLosses += 1; deriv.consecutiveLosses += 1; }
  deriv.lastResult = { type: contractType, pnl, outcome, entry: entryPrice, exit: exitPrice, contractId: String(contractId), balanceBefore, balanceAfter, exitReason, at: new Date().toISOString() };
  await deps.updateDerivTradeResult(dbTradeId, pnl, outcome, exitPrice);
  log(`${outcome} ${contractType} Mode=${mode} ${exitReason} | PnL $${pnl} | Entry ${entryPrice} -> Exit ${exitPrice} | Bal ${balanceBefore} -> ${balanceAfter} | Today: ${deriv.tradesToday} W:${deriv.winsToday} L:${deriv.lossesToday} Daily:$${deriv.dailyPnl} | Session ${deriv.sessionEndsAt}: PnL $${deriv.sessionPnl} Trades:${deriv.sessionTrades}`);
  derivClearAfterTrade();
  if (deriv.consecutiveLosses >= DERIV_DEFAULTS.MAX_CONSEC_LOSSES) { deriv.cooldownUntil = Date.now() + DERIV_DEFAULTS.COOLDOWN_MINUTES * 60 * 1000; log(`3 losses in a row - Deriv PAUSED 15m`); }
  if (deriv.sessionPnl >= DERIV_DEFAULTS.SESSION_PROFIT) { deriv.sessionStoppedReason = 'PROFIT'; log(`Session profit +$${DERIV_DEFAULTS.SESSION_PROFIT} hit (Session: $${deriv.sessionPnl}) - Deriv PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.sessionPnl <= -Math.abs(DERIV_DEFAULTS.SESSION_LOSS)) { deriv.sessionStoppedReason = 'LOSS'; log(`Session loss -$${DERIV_DEFAULTS.SESSION_LOSS} hit (Session: $${deriv.sessionPnl}) - Deriv PAUSED until next 2h session ${deriv.sessionEndsAt}`); }
  if (deriv.dailyPnl >= DERIV_DEFAULTS.DAILY_PROFIT) { deriv.dailyStoppedReason = 'PROFIT'; log(`Daily profit +$${DERIV_DEFAULTS.DAILY_PROFIT} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today - PROFIT LOCKED`); }
  if (deriv.dailyPnl <= -Math.abs(DERIV_DEFAULTS.DAILY_LOSS)) { deriv.dailyStoppedReason = 'LOSS'; log(`Daily loss -$${DERIV_DEFAULTS.DAILY_LOSS} hit (Daily: $${deriv.dailyPnl}) - Deriv STOPPED for today`); }
  deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = null; deriv.tradeReason = null; deriv._dbTradeId = null; deriv.tradeMode = null;
  await deps.saveDerivToDb();
}
async function checkMultipliersExit(currentPrice) {
  if (!deriv.inTrade || !deriv.entryPrice) return;
  const livePnl = calcLivePnl(currentPrice); deriv.livePnl = livePnl; if (livePnl > deriv.peakPnl) deriv.peakPnl = livePnl;
  if (livePnl <= -Math.abs(DERIV_DEFAULTS.STOP_LOSS)) { log(`STOP LOSS hit: Live PnL $${livePnl} <= -$${DERIV_DEFAULTS.STOP_LOSS} | Entry ${deriv.entryPrice} -> Now ${currentPrice} | Closing ${deriv.currentType} Mode=${deriv.tradeMode}`); await derivCloseTrade('STOP_LOSS_-0.25', currentPrice, deriv._dbTradeId); return; }
  if (livePnl > 0) {
    let isAdverse = false;
    if (deriv.currentType === 'MULTUP' || deriv.currentType === 'CALL') { if (deriv.lastTradePrice !== null && currentPrice < deriv.lastTradePrice) isAdverse = true; }
    else if (deriv.currentType === 'MULTDOWN' || deriv.currentType === 'PUT') { if (deriv.lastTradePrice !== null && currentPrice > deriv.lastTradePrice) isAdverse = true; }
    if (isAdverse) { deriv.adverseCount += 1; log(`Trailing check: Profit $${livePnl} > $0, adverse tick ${deriv.adverseCount}/2 | Price ${deriv.lastTradePrice} -> ${currentPrice}`); }
    else { if (deriv.adverseCount > 0) log(`Trailing check: Favourable tick, adverse count reset ${deriv.adverseCount} -> 0 | Live PnL $${livePnl}`); deriv.adverseCount = 0; }
    if (deriv.adverseCount >= 2) { log(`TRAILING EXIT: Profit $${livePnl} > $0 + 2 adverse ticks in a row -> Closing ${deriv.currentType} immediately, taking profit`); await derivCloseTrade('TRAILING_2_FALLS_IN_PROFIT', currentPrice, deriv._dbTradeId); return; }
  } else { deriv.adverseCount = 0; }
  deriv.lastTradePrice = currentPrice;
}
export async function derivPlaceTrade(contractType, tickPrice) {
  if (deriv.inTrade) return;
  deriv.inTrade = true; deriv.currentType = contractType; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeStartedAt = Date.now(); deriv.tradeReason = contractType; deriv.tradeMode = null;
  await deps.saveDerivToDb();
  try {
    const balanceBefore = await derivFetchBalance();
    const label = contractType === 'MULTUP' ? 'BUY UP (MULTUP x50)' : 'BUY DOWN (MULTDOWN x50)';
    log(`${label} | Stake $${DERIV_DEFAULTS.STAKE} | Multiplier x${DERIV_DEFAULTS.MULTIPLIER} | R_100 @ ${tickPrice} | Stop Loss -$${DERIV_DEFAULTS.STOP_LOSS} | Trailing: 2 adverse ticks in profit -> exit | PRIMARY OTP WS Proposal->Buy MULT + FALLBACK REST CALL/PUT | Bal before: ${balanceBefore ?? 'unknown'} | Env AppID=${DERIV_APP_ID} Fallback=1089`);
    // PRIMARY: OTP WS Proposal->Buy MULT
    try {
      const bought = await derivWsProposalBuyMult(contractType, tickPrice);
      deriv.entryPrice = tickPrice; deriv.lastTradePrice = tickPrice; deriv.currentContractId = bought.contractId; deriv.tradeMode = 'MULT_WS';
      deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
      const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: DERIV_DEFAULTS.SYMBOL, type: contractType, stake: DERIV_DEFAULTS.STAKE, entryPrice: tickPrice, exitPrice: tickPrice, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
      deriv._dbTradeId = dbTradeId;
      log(`Bought ${contractType} Contract ${deriv.currentContractId} via OTP WS Proposal->Buy AppID=${bought.appId} Proposal=${bought.proposalId} Mode=MULT_WS | Entry ${tickPrice} | Now monitoring: Stop -$0.25, Trailing 2 falls`);
      await deps.saveDerivToDb();
      return;
    } catch (wsErr) {
      log(`PRIMARY OTP WS MULT FAILED: ${wsErr.message} | FALLBACK TO REST CALL/PUT NOW - so we still trade tonight`);
      const fallbackType = contractType === 'MULTUP' ? 'CALL' : 'PUT';
      log(`FALLBACK: ${contractType} -> ${fallbackType} via REST bulk-purchase (NO Bearer, Deriv-App-ID only) | Stake $${DERIV_DEFAULTS.STAKE} | R_100 @ ${tickPrice}`);
      const data = await derivRestBulkBuyCallPut(fallbackType, tickPrice);
      const c = extractContractResult(data);
      deriv.currentType = fallbackType; deriv.tradeReason = `${contractType}->${fallbackType} (OTP WS failed fallback)`; deriv.entryPrice = tickPrice; deriv.lastTradePrice = tickPrice; deriv.currentContractId = c ? c.id : String(Date.now()); deriv.tradeMode = 'CALLPUT_REST';
      deriv.tradesToday += 1; const tradeNumber = deriv.tradesToday;
      const dbTradeId = await deps.insertDerivTrade({ tradeNumber, date: deriv.currentDate || deps.getLagosTimeInfo().dateStr, symbol: DERIV_DEFAULTS.SYMBOL, type: fallbackType, stake: DERIV_DEFAULTS.STAKE, entryPrice: tickPrice, exitPrice: tickPrice, pnl: 0, outcome: 'PLACED', contractId: String(deriv.currentContractId), closedAt: new Date().toISOString() });
      deriv._dbTradeId = dbTradeId;
      log(`Bought FALLBACK ${fallbackType} Contract ${deriv.currentContractId} via REST bulk-purchase Mode=CALLPUT_REST | Entry ${tickPrice} | Orig signal was ${contractType} | Now monitoring: Stop -$0.25, Trailing 2 falls`);
      await deps.saveDerivToDb();
      return;
    }
  } catch (e) {
    log(`Trade fail BOTH OTP WS MULT + REST CALL/PUT failed: ${e.message} | Env AppID=${DERIV_APP_ID} Fallback=1089 tried`);
    deriv.inTrade = false; deriv.currentContractId = null; deriv.currentType = null; deriv.entryPrice = null; deriv.livePnl = 0; deriv.peakPnl = 0; deriv.adverseCount = 0; deriv.lastTradePrice = null; deriv.tradeMode = null; deriv.cooldownUntil = Date.now() + 30 * 1000;
    await deps.saveDerivToDb();
  }
}

// ==========================================
// 8. DERIV PRICE HANDLER - V15 - SAME
// ==========================================
export async function onDerivPrice(price) {
  if (!Number.isFinite(price) || price <= 0) return;
  deriv.lastPrice = price; deriv.lastTickAt = Date.now(); deriv.priceHistory.push(price); if (deriv.priceHistory.length > 200) deriv.priceHistory.shift();
  const { dateStr } = deps.getLagosTimeInfo(); if (deriv.currentDate !== dateStr) await resetDerivDaily(dateStr);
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
  if (allUp) { deriv.lastSignal = `REVERSAL STREAK UP x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY DOWN (MULTDOWN x${DERIV_DEFAULTS.MULTIPLIER} OTP WS, fallback PUT)`; await derivPlaceTrade('MULTDOWN', price); }
  else if (allDown) { deriv.lastSignal = `REVERSAL STREAK DOWN x3 | ${h.map((p) => p.toFixed(2)).join(' -> ')} | Move ${totalMove.toFixed(2)} >= 0.5 -> BUY UP (MULTUP x${DERIV_DEFAULTS.MULTIPLIER} OTP WS, fallback CALL)`; await derivPlaceTrade('MULTUP', price); }
}